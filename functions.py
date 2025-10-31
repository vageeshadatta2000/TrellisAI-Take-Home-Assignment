"""
Function stubs that simulate business logic and failures.
These functions must call flaky_call() and include DB read/write notes.
"""
import asyncio
import random
from typing import Any, Dict, Optional


async def flaky_call() -> None:
    """
    Error/Timeout Simulation Helper (You cannot change this function).
    Must be called from all Function Stubs.
    
    Either raise an error or sleep long enough to trigger an activity timeout.
    """
    rand_num = random.random()
    if rand_num < 0.33:
        raise RuntimeError("Forced failure for testing")
    if rand_num < 0.67:
        await asyncio.sleep(300)  # Expect the activity layer to time out before this completes


async def receive_order(
    order_id: str,
    address: Dict[str, Any],
    amount: float,
) -> Dict[str, Any]:
    """
    ReceiveOrder function stub.
    
    DB Notes:
    - READ: Check if order_id already exists (idempotency)
    - WRITE: INSERT INTO orders (id, state, address_json, created_at, updated_at)
    """
    await flaky_call()
    
    return {
        "order_id": order_id,
        "status": "received",
        "address": address,
        "amount": amount,
    }


async def validate_order(
    order_id: str,
    address: Dict[str, Any],
    amount: float,
) -> Dict[str, Any]:
    """
    ValidateOrder function stub.
    
    DB Notes:
    - READ: SELECT FROM orders WHERE id = order_id
    - WRITE: UPDATE orders SET state = 'validated', updated_at = NOW()
    """
    await flaky_call()
    
    # Simulate validation logic
    if amount <= 0:
        raise ValueError("Order amount must be positive")
    
    if not address.get("street") or not address.get("city"):
        raise ValueError("Invalid shipping address")
    
    return {
        "order_id": order_id,
        "status": "validated",
        "valid": True,
    }


async def charge_payment(
    payment_id: str,
    order_id: str,
    amount: float,
) -> Dict[str, Any]:
    """
    ChargePayment function stub.
    
    DB Notes:
    - READ: SELECT FROM payments WHERE payment_id = payment_id (idempotency check)
    - WRITE: INSERT INTO payments (payment_id, order_id, status, amount, created_at)
             ON CONFLICT (payment_id) DO NOTHING
    - WRITE: UPDATE orders SET state = 'paid', updated_at = NOW()
    """
    await flaky_call()
    
    # Simulate payment logic
    if amount > 10000:
        raise ValueError("Payment amount exceeds limit")
    
    return {
        "payment_id": payment_id,
        "order_id": order_id,
        "status": "charged",
        "amount": amount,
        "transaction_id": f"txn_{payment_id}",
    }


async def prepare_package(
    order_id: str,
    address: Dict[str, Any],
) -> Dict[str, Any]:
    """
    PreparePackage function stub.
    
    DB Notes:
    - READ: SELECT FROM orders WHERE id = order_id
    - WRITE: INSERT INTO events (order_id, type, payload_json, ts)
             VALUES (order_id, 'package_prepared', {...}, NOW())
    """
    await flaky_call()
    
    return {
        "order_id": order_id,
        "status": "prepared",
        "package_id": f"pkg_{order_id}",
        "weight": 2.5,
    }


async def dispatch_carrier(
    order_id: str,
    package_id: str,
    address: Dict[str, Any],
) -> Dict[str, Any]:
    """
    DispatchCarrier function stub.
    
    DB Notes:
    - READ: SELECT FROM orders WHERE id = order_id
    - WRITE: INSERT INTO events (order_id, type, payload_json, ts)
             VALUES (order_id, 'carrier_dispatched', {...}, NOW())
    - WRITE: UPDATE orders SET state = 'dispatched', updated_at = NOW()
    """
    await flaky_call()
    
    return {
        "order_id": order_id,
        "package_id": package_id,
        "status": "dispatched",
        "tracking_number": f"TRK{order_id[:8]}",
        "carrier": "UPS",
    }

