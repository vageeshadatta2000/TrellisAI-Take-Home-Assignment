"""
Temporal worker for ShippingWorkflow (runs on separate task queue).
"""
import asyncio
import logging
from temporalio.client import Client
from temporalio.worker import Worker

from activities import (
    prepare_package_activity,
    dispatch_carrier_activity,
)
from workflows import ShippingWorkflow
from dotenv import load_dotenv
import os

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


async def main():
    temporal_host = os.getenv("TEMPORAL_HOST", "localhost:7233")
    temporal_namespace = os.getenv("TEMPORAL_NAMESPACE", "default")
    task_queue = os.getenv("SHIPPING_TASK_QUEUE", "shipping-tq")
    
    logger.info(f"Connecting to Temporal at {temporal_host}")
    client = await Client.connect(
        target_host=temporal_host,
        namespace=temporal_namespace,
    )
    
    logger.info(f"Starting shipping worker on task queue: {task_queue}")
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[ShippingWorkflow],
        activities=[
            prepare_package_activity,
            dispatch_carrier_activity,
        ],
    )
    
    logger.info("Shipping worker started, waiting for tasks...")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())

