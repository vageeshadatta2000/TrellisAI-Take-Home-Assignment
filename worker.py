"""
Temporal worker that handles OrderWorkflow activities.
"""
import asyncio
import logging
from temporalio.client import Client
from temporalio.worker import Worker

from activities import (
    receive_order_activity,
    validate_order_activity,
    charge_payment_activity,
)
from workflows import OrderWorkflow
from dotenv import load_dotenv
import os

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main():
    temporal_host = os.getenv("TEMPORAL_HOST", "localhost:7233")
    temporal_namespace = os.getenv("TEMPORAL_NAMESPACE", "default")
    task_queue = os.getenv("ORDER_TASK_QUEUE", "order-tq")
    
    logger.info(f"Connecting to Temporal at {temporal_host}")
    client = await Client.connect(
        target_host=temporal_host,
        namespace=temporal_namespace,
    )
    
    logger.info(f"Starting worker on task queue: {task_queue}")
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[OrderWorkflow],
        activities=[
            receive_order_activity,
            validate_order_activity,
            charge_payment_activity,
        ],
    )
    
    logger.info("Worker started, waiting for tasks...")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())

