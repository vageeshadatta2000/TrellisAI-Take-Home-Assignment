"""
FastAPI endpoints for workflow management.
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Dict, Any, Optional
from datetime import timedelta
import asyncio
import logging
from temporalio.client import Client
from temporalio.service import RPCError

from workflows import OrderWorkflow, OrderWorkflowInput
from database import Database
from dotenv import load_dotenv
import os

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Trellis Order Workflow API")

# Initialize database
db = Database()

# Temporal client (will be initialized on startup)
temporal_client: Optional[Client] = None


@app.on_event("startup")
async def startup_event():
    """Initialize Temporal client on startup."""
    global temporal_client
    temporal_host = os.getenv("TEMPORAL_HOST", "localhost:7233")
    temporal_namespace = os.getenv("TEMPORAL_NAMESPACE", "default")
    
    logger.info(f"Connecting to Temporal at {temporal_host}")
    temporal_client = await Client.connect(
        target_host=temporal_host,
        namespace=temporal_namespace,
    )
    logger.info("Temporal client connected")


@app.on_event("shutdown")
async def shutdown_event():
    """Close Temporal client on shutdown."""
    global temporal_client
    if temporal_client:
        temporal_client = None
        logger.info("Temporal client shutdown")


class StartOrderRequest(BaseModel):
    payment_id: str
    address: Dict[str, Any]
    amount: float


class UpdateAddressRequest(BaseModel):
    address: Dict[str, Any]


@app.post("/orders/{order_id}/start")
async def start_order(order_id: str, request: StartOrderRequest):
    """
    Starts OrderWorkflow with a provided payment_id.
    """
    if not temporal_client:
        raise HTTPException(status_code=503, detail="Temporal client not connected")
    
    try:
        workflow_input = OrderWorkflowInput(
            order_id=order_id,
            payment_id=request.payment_id,
            address=request.address,
            amount=request.amount,
        )
        
        # Start workflow with 15 second execution timeout (as per requirement)
        workflow_handle = await temporal_client.start_workflow(
            OrderWorkflow.run,
            workflow_input,
            id=f"order-{order_id}",
            task_queue="order-tq",
            execution_timeout=timedelta(seconds=15),  # 15 seconds as per requirement
        )
        
        logger.info(f"Started OrderWorkflow for order_id={order_id}, workflow_id={workflow_handle.id}")
        
        return {
            "order_id": order_id,
            "workflow_id": workflow_handle.id,
            "status": "started",
        }
    except RPCError as e:
        logger.error(f"Failed to start workflow: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to start workflow: {str(e)}")
    except Exception as e:
        logger.error(f"Unexpected error starting workflow: {e}")
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@app.post("/orders/{order_id}/signals/cancel")
async def cancel_order(order_id: str):
    """
    Sends the CancelOrder signal.
    """
    if not temporal_client:
        raise HTTPException(status_code=503, detail="Temporal client not connected")
    
    try:
        workflow_handle = temporal_client.get_workflow_handle(f"order-{order_id}")
        await workflow_handle.signal(OrderWorkflow.cancel_order)
        
        logger.info(f"Sent CancelOrder signal for order_id={order_id}")
        
        return {
            "order_id": order_id,
            "status": "cancellation_signal_sent",
        }
    except RPCError as e:
        logger.error(f"Failed to send cancel signal: {e}")
        raise HTTPException(status_code=404, detail=f"Workflow not found: {str(e)}")
    except Exception as e:
        logger.error(f"Unexpected error sending cancel signal: {e}")
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@app.post("/orders/{order_id}/signals/update-address")
async def update_address(order_id: str, request: UpdateAddressRequest):
    """
    Sends the UpdateAddress signal.
    """
    if not temporal_client:
        raise HTTPException(status_code=503, detail="Temporal client not connected")
    
    try:
        workflow_handle = temporal_client.get_workflow_handle(f"order-{order_id}")
        await workflow_handle.signal(OrderWorkflow.update_address, request.address)
        
        logger.info(f"Sent UpdateAddress signal for order_id={order_id}")
        
        return {
            "order_id": order_id,
            "status": "address_update_signal_sent",
        }
    except RPCError as e:
        logger.error(f"Failed to send update address signal: {e}")
        raise HTTPException(status_code=404, detail=f"Workflow not found: {str(e)}")
    except Exception as e:
        logger.error(f"Unexpected error sending update address signal: {e}")
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@app.post("/orders/{order_id}/signals/approve")
async def approve_order(order_id: str):
    """
    Sends the ApproveOrder signal (for manual review).
    """
    if not temporal_client:
        raise HTTPException(status_code=503, detail="Temporal client not connected")
    
    try:
        workflow_handle = temporal_client.get_workflow_handle(f"order-{order_id}")
        await workflow_handle.signal(OrderWorkflow.approve_order)
        
        logger.info(f"Sent ApproveOrder signal for order_id={order_id}")
        
        return {
            "order_id": order_id,
            "status": "approval_signal_sent",
        }
    except RPCError as e:
        logger.error(f"Failed to send approve signal: {e}")
        raise HTTPException(status_code=404, detail=f"Workflow not found: {str(e)}")
    except Exception as e:
        logger.error(f"Unexpected error sending approve signal: {e}")
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@app.get("/orders/{order_id}/status")
async def get_order_status(order_id: str):
    """
    Queries OrderWorkflow.status() to retrieve current state, including:
    - Current step
    - Retry counts
    - Recent errors
    """
    if not temporal_client:
        raise HTTPException(status_code=503, detail="Temporal client not connected")
    
    try:
        workflow_handle = temporal_client.get_workflow_handle(f"order-{order_id}")
        
        # Query workflow status (includes current_step and last_error)
        workflow_status = await workflow_handle.query(OrderWorkflow.status)
        
        # Get database order status
        db_order = db.get_order(order_id)
        
        # Get workflow execution history to extract retry counts and errors
        retry_counts = {}
        recent_errors = []
        
        try:
            # Get workflow execution description for basic info
            description = await workflow_handle.describe()
            
            # Fetch workflow history to extract retry counts and errors
            history = await workflow_handle.fetch_history()
            
            # Parse history to extract retry information and errors
            activity_attempts = {}  # Track attempts per scheduled event ID
            activity_types = {}  # Map scheduled event IDs to activity type names
            
            # Iterate through history events to extract retry counts and errors
            for event in history.events:
                # Track activity scheduled events to identify activity types
                if event.HasField("activity_task_scheduled_event_attributes"):
                    attrs = event.activity_task_scheduled_event_attributes
                    scheduled_id = event.event_id
                    activity_type = attrs.activity_type.name if hasattr(attrs.activity_type, 'name') else "unknown"
                    activity_types[scheduled_id] = activity_type
                
                # Track activity retry attempts (multiple started events for same scheduled_id = retries)
                if event.HasField("activity_task_started_event_attributes"):
                    attrs = event.activity_task_started_event_attributes
                    scheduled_id = attrs.scheduled_event_id if hasattr(attrs, 'scheduled_event_id') else None
                    if scheduled_id:
                        if scheduled_id not in activity_attempts:
                            activity_attempts[scheduled_id] = 0
                        activity_attempts[scheduled_id] += 1
                
                # Track activity failures
                if event.HasField("activity_task_failed_event_attributes"):
                    attrs = event.activity_task_failed_event_attributes
                    scheduled_id = attrs.scheduled_event_id if hasattr(attrs, 'scheduled_event_id') else None
                    activity_type = activity_types.get(scheduled_id, "unknown") if scheduled_id else "unknown"
                    
                    error_msg = ""
                    if hasattr(attrs, 'failure') and attrs.failure:
                        # Try to extract error message from failure
                        failure = attrs.failure
                        if hasattr(failure, 'message') and failure.message:
                            error_msg = failure.message
                        elif hasattr(failure, 'cause') and failure.cause:
                            if hasattr(failure.cause, 'message') and failure.cause.message:
                                error_msg = failure.cause.message
                    
                    if error_msg:
                        recent_errors.append({
                            "activity": activity_type,
                            "message": error_msg,
                            "attempt": activity_attempts.get(scheduled_id, 1) if scheduled_id else 1,
                        })
                
                # Track workflow failures
                if event.HasField("workflow_execution_failed_event_attributes"):
                    attrs = event.workflow_execution_failed_event_attributes
                    if hasattr(attrs, 'failure') and attrs.failure:
                        failure = attrs.failure
                        error_msg = ""
                        if hasattr(failure, 'message') and failure.message:
                            error_msg = failure.message
                        elif hasattr(failure, 'cause') and failure.cause:
                            if hasattr(failure.cause, 'message') and failure.cause.message:
                                error_msg = failure.cause.message
                        if error_msg:
                            recent_errors.append({
                                "type": "workflow",
                                "message": error_msg,
                            })
            
            # Calculate retry counts per activity type
            for scheduled_id, attempts in activity_attempts.items():
                if attempts > 1:  # Only show if retries occurred
                    activity_type = activity_types.get(scheduled_id, f"activity_{scheduled_id}")
                    if activity_type not in retry_counts:
                        retry_counts[activity_type] = 0
                    retry_counts[activity_type] = max(retry_counts[activity_type], attempts - 1)
        
        except Exception as e:
            logger.warning(f"Could not fetch workflow history for retry info: {e}")
            # Continue without retry info
        
        # Try to get workflow result if completed
        result = None
        workflow_completed = False
        try:
            result = await asyncio.wait_for(workflow_handle.result(), timeout=0.1)
            workflow_completed = True
        except (asyncio.TimeoutError, RPCError):
            # Workflow still running or not found
            pass
        
        # Determine current step from workflow status or database
        current_step = workflow_status.get("current_step") or (db_order.state if db_order else "unknown")
        
        return {
            "order_id": order_id,
            "current_step": current_step,
            "workflow_status": workflow_status,
            "retry_counts": retry_counts,
            "recent_errors": recent_errors[-5:] if recent_errors else [],  # Last 5 errors
            "database_order": {
                "id": db_order.id if db_order else None,
                "state": db_order.state if db_order else None,
                "created_at": db_order.created_at.isoformat() if db_order else None,
            } if db_order else None,
            "workflow_completed": workflow_completed,
            "workflow_result": result,
        }
    except RPCError as e:
        logger.error(f"Failed to query workflow status: {e}")
        raise HTTPException(status_code=404, detail=f"Workflow not found: {str(e)}")
    except Exception as e:
        logger.error(f"Unexpected error querying workflow status: {e}")
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@app.get("/health")
async def health():
    """Health check endpoint."""
    return {
        "status": "healthy",
        "temporal_connected": temporal_client is not None,
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)

