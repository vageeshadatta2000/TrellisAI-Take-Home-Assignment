"""
Temporal activities that call the function stubs and handle database persistence.
"""
from typing import Dict, Any
from temporalio import activity
from temporalio.common import RetryPolicy

from functions import (
    receive_order,
    validate_order,
    charge_payment,
    prepare_package,
    dispatch_carrier,
)
from database import Database

db = Database()


@activity.defn
async def receive_order_activity(
    order_id: str,
    address: Dict[str, Any],
    amount: float,
) -> Dict[str, Any]:
    """
    ReceiveOrder activity.
    Calls receive_order() function and persists to database.
    """
    activity.logger.info(f"ReceiveOrder activity started for order_id={order_id}")
    
    existing_order = db.get_order(order_id)
    if existing_order:
        activity.logger.info(f"Order {order_id} already exists, returning existing")
        return {
            "order_id": order_id,
            "status": existing_order.state,
            "address": existing_order.address_json,
            "amount": amount,
        }
    
    result = await receive_order(order_id, address, amount)
    db.create_order(order_id, "received", address)
    db.create_event(order_id, "order_received", result)
    
    activity.logger.info(f"Order {order_id} received and persisted")
    return result


@activity.defn
async def validate_order_activity(
    order_id: str,
    address: Dict[str, Any],
    amount: float,
) -> Dict[str, Any]:
    """
    ValidateOrder activity.
    Calls validate_order() function and persists to database.
    """
    activity.logger.info(f"ValidateOrder activity started for order_id={order_id}")
    
    order = db.get_order(order_id)
    if not order:
        raise ValueError(f"Order {order_id} not found")
    
    result = await validate_order(order_id, address, amount)
    db.update_order_state(order_id, "validated")
    db.create_event(order_id, "order_validated", result)
    
    activity.logger.info(f"Order {order_id} validated and persisted")
    return result


@activity.defn
async def charge_payment_activity(
    payment_id: str,
    order_id: str,
    amount: float,
) -> Dict[str, Any]:
    """
    ChargePayment activity.
    Calls charge_payment() function and persists to database with idempotency.
    """
    activity.logger.info(f"ChargePayment activity started for payment_id={payment_id}, order_id={order_id}")
    
    session = db.get_session()
    try:
        from database import Payment
        existing_payment = session.query(Payment).filter(Payment.payment_id == payment_id).first()
        if existing_payment and existing_payment.status == "charged":
            activity.logger.info(f"Payment {payment_id} already charged (idempotent)")
            return {
                "payment_id": payment_id,
                "order_id": order_id,
                "status": "charged",
                "amount": existing_payment.amount,
            }
    finally:
        session.close()
    
    result = await charge_payment(payment_id, order_id, amount)
    db.create_payment(payment_id, order_id, "charged", amount)
    db.update_order_state(order_id, "paid")
    db.create_event(order_id, "payment_charged", result)
    
    activity.logger.info(f"Payment {payment_id} charged and persisted")
    return result


@activity.defn
async def prepare_package_activity(
    order_id: str,
    address: Dict[str, Any],
) -> Dict[str, Any]:
    """
    PreparePackage activity.
    Calls prepare_package() function and persists to database.
    """
    activity.logger.info(f"PreparePackage activity started for order_id={order_id}")
    
    order = db.get_order(order_id)
    if not order:
        raise ValueError(f"Order {order_id} not found")
    
    result = await prepare_package(order_id, address)
    db.create_event(order_id, "package_prepared", result)
    
    activity.logger.info(f"Package prepared for order {order_id}")
    return result


@activity.defn
async def dispatch_carrier_activity(
    order_id: str,
    package_id: str,
    address: Dict[str, Any],
) -> Dict[str, Any]:
    """
    DispatchCarrier activity.
    Calls dispatch_carrier() function and persists to database.
    """
    activity.logger.info(f"DispatchCarrier activity started for order_id={order_id}, package_id={package_id}")
    
    order = db.get_order(order_id)
    if not order:
        raise ValueError(f"Order {order_id} not found")
    
    result = await dispatch_carrier(order_id, package_id, address)
    db.create_event(order_id, "carrier_dispatched", result)
    db.update_order_state(order_id, "dispatched")
    
    activity.logger.info(f"Carrier dispatched for order {order_id}")
    return result

