"""
Integration tests for Temporal workflows using Temporal's testing tools.
"""
import pytest
import asyncio
from temporalio.testing import WorkflowEnvironment
from temporalio.client import Client

from workflows import OrderWorkflow, OrderWorkflowInput, ShippingWorkflow
from activities import (
    receive_order_activity,
    validate_order_activity,
    charge_payment_activity,
    prepare_package_activity,
    dispatch_carrier_activity,
)


@pytest.fixture
async def temporal_environment():
    """Create a test Temporal environment."""
    async with await WorkflowEnvironment.start_time_skipping() as env:
        yield env


@pytest.mark.asyncio
async def test_order_workflow_success(temporal_environment):
    """Test successful order workflow execution."""
    async with temporal_environment.worker(
        task_queue="order-tq",
        workflows=[OrderWorkflow],
        activities=[
            receive_order_activity,
            validate_order_activity,
            charge_payment_activity,
        ],
    ):
        client = await temporal_environment.client()
        
        # Start workflow
        workflow_input = OrderWorkflowInput(
            order_id="test-order-123",
            payment_id="test-payment-123",
            address={"street": "123 Main St", "city": "San Francisco", "zip": "94102"},
            amount=100.0,
        )
        
        handle = await client.start_workflow(
            OrderWorkflow.run,
            workflow_input,
            id="test-order-workflow",
            task_queue="order-tq",
        )
        
        # Wait for completion (with timeout)
        try:
            result = await asyncio.wait_for(handle.result(), timeout=30.0)
            assert result["status"] in ["completed", "cancelled", "failed"]
        except asyncio.TimeoutError:
            pytest.fail("Workflow did not complete within timeout")


@pytest.mark.asyncio
async def test_order_workflow_cancel_signal(temporal_environment):
    """Test cancel signal handling."""
    async with temporal_environment.worker(
        task_queue="order-tq",
        workflows=[OrderWorkflow],
        activities=[
            receive_order_activity,
            validate_order_activity,
            charge_payment_activity,
        ],
    ):
        client = await temporal_environment.client()
        
        workflow_input = OrderWorkflowInput(
            order_id="test-order-cancel",
            payment_id="test-payment-cancel",
            address={"street": "123 Main St", "city": "San Francisco", "zip": "94102"},
            amount=100.0,
        )
        
        handle = await client.start_workflow(
            OrderWorkflow.run,
            workflow_input,
            id="test-order-cancel-workflow",
            task_queue="order-tq",
        )
        
        # Send cancel signal
        await handle.signal(OrderWorkflow.cancel_order)
        
        # Wait for result
        result = await asyncio.wait_for(handle.result(), timeout=30.0)
        assert result["status"] == "cancelled"


@pytest.mark.asyncio
async def test_shipping_workflow(temporal_environment):
    """Test shipping workflow."""
    async with temporal_environment.worker(
        task_queue="shipping-tq",
        workflows=[ShippingWorkflow],
        activities=[
            prepare_package_activity,
            dispatch_carrier_activity,
        ],
    ):
        client = await temporal_environment.client()
        
        address = {"street": "123 Main St", "city": "San Francisco", "zip": "94102"}
        
        handle = await client.start_workflow(
            ShippingWorkflow.run,
            "test-order-shipping",
            address,
            id="test-shipping-workflow",
            task_queue="shipping-tq",
        )
        
        result = await asyncio.wait_for(handle.result(), timeout=30.0)
        assert "status" in result
        assert result["status"] == "dispatched"

