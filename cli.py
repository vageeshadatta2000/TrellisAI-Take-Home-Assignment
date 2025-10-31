#!/usr/bin/env python3
"""
Simple CLI for interacting with the Order Workflow API.
"""
import argparse
import requests
import json
import sys

BASE_URL = "http://localhost:8000"


def start_order(order_id: str, payment_id: str, address: dict, amount: float):
    """Start an order workflow."""
    url = f"{BASE_URL}/orders/{order_id}/start"
    payload = {
        "payment_id": payment_id,
        "address": address,
        "amount": amount,
    }
    
    response = requests.post(url, json=payload)
    response.raise_for_status()
    print(json.dumps(response.json(), indent=2))


def cancel_order(order_id: str):
    """Cancel an order."""
    url = f"{BASE_URL}/orders/{order_id}/signals/cancel"
    response = requests.post(url)
    response.raise_for_status()
    print(json.dumps(response.json(), indent=2))


def update_address(order_id: str, address: dict):
    """Update order shipping address."""
    url = f"{BASE_URL}/orders/{order_id}/signals/update-address"
    payload = {"address": address}
    response = requests.post(url, json=payload)
    response.raise_for_status()
    print(json.dumps(response.json(), indent=2))


def approve_order(order_id: str):
    """Approve an order (for manual review)."""
    url = f"{BASE_URL}/orders/{order_id}/signals/approve"
    response = requests.post(url)
    response.raise_for_status()
    print(json.dumps(response.json(), indent=2))


def get_status(order_id: str):
    """Get order status."""
    url = f"{BASE_URL}/orders/{order_id}/status"
    response = requests.get(url)
    response.raise_for_status()
    print(json.dumps(response.json(), indent=2))


def main():
    parser = argparse.ArgumentParser(description="Trellis Order Workflow CLI")
    subparsers = parser.add_subparsers(dest="command", help="Command to execute")
    
    # Start order
    start_parser = subparsers.add_parser("start", help="Start an order workflow")
    start_parser.add_argument("order_id", help="Order ID")
    start_parser.add_argument("payment_id", help="Payment ID")
    start_parser.add_argument("--address", required=True, help="Address JSON string")
    start_parser.add_argument("--amount", type=float, required=True, help="Order amount")
    
    # Cancel order
    cancel_parser = subparsers.add_parser("cancel", help="Cancel an order")
    cancel_parser.add_argument("order_id", help="Order ID")
    
    # Update address
    update_parser = subparsers.add_parser("update-address", help="Update shipping address")
    update_parser.add_argument("order_id", help="Order ID")
    update_parser.add_argument("--address", required=True, help="Address JSON string")
    
    # Approve order
    approve_parser = subparsers.add_parser("approve", help="Approve an order")
    approve_parser.add_argument("order_id", help="Order ID")
    
    # Get status
    status_parser = subparsers.add_parser("status", help="Get order status")
    status_parser.add_argument("order_id", help="Order ID")
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        sys.exit(1)
    
    try:
        if args.command == "start":
            address = json.loads(args.address)
            start_order(args.order_id, args.payment_id, address, args.amount)
        elif args.command == "cancel":
            cancel_order(args.order_id)
        elif args.command == "update-address":
            address = json.loads(args.address)
            update_address(args.order_id, address)
        elif args.command == "approve":
            approve_order(args.order_id)
        elif args.command == "status":
            get_status(args.order_id)
    except requests.exceptions.RequestException as e:
        print(f"Error: {e}", file=sys.stderr)
        if hasattr(e, 'response') and e.response is not None:
            print(f"Response: {e.response.text}", file=sys.stderr)
        sys.exit(1)
    except json.JSONDecodeError as e:
        print(f"JSON decode error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()

