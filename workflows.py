"""
Temporal workflows: OrderWorkflow and ShippingWorkflow.
"""
from datetime import timedelta
from typing import Dict, Any, Optional
from dataclasses import dataclass

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

from activities import (
    receive_order_activity,
    validate_order_activity,
    charge_payment_activity,
    prepare_package_activity,
    dispatch_carrier_activity,
)


@dataclass
class OrderWorkflowInput:
    order_id: str
    payment_id: str
    address: Dict[str, Any]
    amount: float


@dataclass
class OrderWorkflowState:
    status: str
    current_step: str
    error: Optional[str] = None
    retry_count: int = 0


@workflow.defn
class OrderWorkflow:
    def __init__(self):
        self.cancelled = False
        self.approved = False
        self.address_updated = False
        self.new_address: Optional[Dict[str, Any]] = None
        self.dispatch_failed_signal: Optional[str] = None
        self.current_step: str = "starting"
        self.last_error: Optional[str] = None
    
    @workflow.run
    async def run(self, input: OrderWorkflowInput) -> Dict[str, Any]:
        """
        Parent Workflow:
        ReceiveOrder → ValidateOrder → (Timer: ManualReview) → ChargePayment → ShippingWorkflow
        """
        workflow.logger.info(f"Starting OrderWorkflow for order_id={input.order_id}")
        
        state = OrderWorkflowState(status="started", current_step="receive_order")
        self.current_step = "receive_order"
        
        try:
            workflow.logger.info(f"Step 1: ReceiveOrder for order_id={input.order_id}")
            state.current_step = "receive_order"
            self.current_step = "receive_order"
            receive_result = await workflow.execute_activity(
                receive_order_activity,
                args=[input.order_id, input.address, input.amount],
                start_to_close_timeout=timedelta(seconds=3),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=3,
                ),
            )
            state.status = "received"
            workflow.logger.info(f"Order {input.order_id} received successfully")
            
            workflow.logger.info(f"Step 2: ValidateOrder for order_id={input.order_id}")
            state.current_step = "validate_order"
            self.current_step = "validate_order"
            validate_result = await workflow.execute_activity(
                validate_order_activity,
                args=[input.order_id, input.address, input.amount],
                start_to_close_timeout=timedelta(seconds=3),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=3,
                ),
            )
            state.status = "validated"
            workflow.logger.info(f"Order {input.order_id} validated successfully")
            
            workflow.logger.info(f"Step 3: Manual Review Timer for order_id={input.order_id}")
            state.current_step = "manual_review"
            self.current_step = "manual_review"
            state.status = "pending_review"
            try:
                await workflow.wait_condition(
                    lambda: self.approved or self.cancelled,
                    timeout=timedelta(seconds=2)
                )
            except TimeoutError:
                workflow.logger.info(f"Manual review timer expired, auto-approving order {input.order_id}")
                self.approved = True
            
            if self.cancelled:
                workflow.logger.warning(f"Order {input.order_id} was cancelled during manual review")
                state.status = "cancelled"
                return {
                    "order_id": input.order_id,
                    "status": "cancelled",
                    "reason": "Order cancelled by user",
                }
            
            workflow.logger.info(f"Order {input.order_id} approved in manual review")
            state.status = "approved"
            
            workflow.logger.info(f"Step 4: ChargePayment for order_id={input.order_id}, payment_id={input.payment_id}")
            state.current_step = "charge_payment"
            self.current_step = "charge_payment"
            charge_result = await workflow.execute_activity(
                charge_payment_activity,
                args=[input.payment_id, input.order_id, input.amount],
                start_to_close_timeout=timedelta(seconds=5),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=5,
                ),
            )
            state.status = "paid"
            workflow.logger.info(f"Payment {input.payment_id} charged successfully for order {input.order_id}")
            
            workflow.logger.info(f"Step 5: Starting ShippingWorkflow for order_id={input.order_id}")
            state.current_step = "shipping"
            self.current_step = "shipping"
            
            shipping_address = self.new_address if self.address_updated else input.address
            
            shipping_result = None
            max_retries = 3
            for attempt in range(max_retries):
                try:
                    shipping_result = await workflow.execute_child_workflow(
                        ShippingWorkflow.run,
                        args=[input.order_id, shipping_address],
                        id=f"shipping-{input.order_id}",
                        task_queue="shipping-tq",
                        execution_timeout=timedelta(seconds=10),
                        retry_policy=RetryPolicy(
                            initial_interval=timedelta(seconds=1),
                            backoff_coefficient=2.0,
                            maximum_interval=timedelta(seconds=3),
                            maximum_attempts=3,
                        ),
                    )
                    break
                except ActivityError as e:
                    if self.dispatch_failed_signal:
                        workflow.logger.warning(f"ShippingWorkflow attempt {attempt + 1} failed: {self.dispatch_failed_signal}")
                        self.dispatch_failed_signal = None
                        if attempt < max_retries - 1:
                            continue
                    raise
            
            if not shipping_result:
                raise ApplicationError("ShippingWorkflow failed after retries")
            
            state.status = "completed"
            workflow.logger.info(f"OrderWorkflow completed successfully for order_id={input.order_id}")
            
            return {
                "order_id": input.order_id,
                "status": "completed",
                "payment_id": input.payment_id,
                "shipping": shipping_result,
            }
            
        except ApplicationError as e:
            workflow.logger.error(f"OrderWorkflow failed for order_id={input.order_id}: {e}")
            state.status = "failed"
            state.error = str(e)
            self.last_error = str(e)
            self.current_step = f"failed_at_{state.current_step}"
            raise
        except Exception as e:
            workflow.logger.error(f"OrderWorkflow unexpected error for order_id={input.order_id}: {e}")
            state.status = "failed"
            state.error = str(e)
            self.last_error = str(e)
            self.current_step = f"failed_at_{state.current_step}"
            raise ApplicationError(f"Workflow failed: {str(e)}")
    
    @workflow.signal
    async def cancel_order(self):
        """CancelOrder signal - cancels order before shipment."""
        workflow.logger.info("CancelOrder signal received")
        self.cancelled = True
    
    @workflow.signal
    async def approve_order(self):
        """ApproveOrder signal - approves order for payment (for manual review)."""
        workflow.logger.info("ApproveOrder signal received")
        self.approved = True
    
    @workflow.signal
    async def update_address(self, address: Dict[str, Any]):
        """UpdateAddress signal - updates shipping address prior to dispatch."""
        workflow.logger.info(f"UpdateAddress signal received with address: {address}")
        self.address_updated = True
        self.new_address = address
    
    @workflow.signal
    async def dispatch_failed(self, reason: str):
        """DispatchFailed signal from child workflow."""
        workflow.logger.warning(f"DispatchFailed signal received: {reason}")
        self.dispatch_failed_signal = reason
    
    @workflow.query
    def status(self) -> Dict[str, Any]:
        """Query current workflow status."""
        return {
            "cancelled": self.cancelled,
            "address_updated": self.address_updated,
            "dispatch_failed": self.dispatch_failed_signal,
            "current_step": self.current_step,
            "last_error": self.last_error,
        }


@workflow.defn
class ShippingWorkflow:
    def __init__(self):
        self.dispatch_failed = False
        self.failure_reason: Optional[str] = None
    
    @workflow.run
    async def run(self, order_id: str, address: Dict[str, Any]) -> Dict[str, Any]:
        """
        Child Workflow:
        PreparePackage → DispatchCarrier
        Runs on separate task queue: "shipping-tq"
        """
        workflow.logger.info(f"Starting ShippingWorkflow for order_id={order_id}")
        
        try:
            # Step 1: PreparePackage
            workflow.logger.info(f"Step 1: PreparePackage for order_id={order_id}")
            prepare_result = await workflow.execute_activity(
                prepare_package_activity,
                args=[order_id, address],
                start_to_close_timeout=timedelta(seconds=3),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=3,
                ),
            )
            workflow.logger.info(f"Package prepared for order {order_id}: {prepare_result}")
            
            # Step 2: DispatchCarrier
            workflow.logger.info(f"Step 2: DispatchCarrier for order_id={order_id}")
            dispatch_result = await workflow.execute_activity(
                dispatch_carrier_activity,
                args=[order_id, prepare_result["package_id"], address],
                start_to_close_timeout=timedelta(seconds=5),
                retry_policy=RetryPolicy(
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=2.0,
                    maximum_interval=timedelta(seconds=5),
                    maximum_attempts=5,
                ),
            )
            workflow.logger.info(f"Carrier dispatched for order {order_id}: {dispatch_result}")
            
            return {
                "order_id": order_id,
                "status": "dispatched",
                "package_id": prepare_result["package_id"],
                "tracking_number": dispatch_result["tracking_number"],
            }
            
        except Exception as e:
            workflow.logger.error(f"ShippingWorkflow failed for order_id={order_id}: {e}")
            self.dispatch_failed = True
            self.failure_reason = str(e)
            raise ApplicationError(f"Dispatch failed: {str(e)}")
    
    @workflow.query
    def status(self) -> Dict[str, Any]:
        """Query current shipping workflow status."""
        return {
            "dispatch_failed": self.dispatch_failed,
            "failure_reason": self.failure_reason,
        }

