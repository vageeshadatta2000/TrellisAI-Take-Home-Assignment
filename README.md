# Trellis Order Workflow - Temporal Takehome

This project implements an Order Lifecycle orchestration system using Temporal's open-source SDK. It demonstrates workflows, activities, signals, timers, child workflows, and database persistence.

## Overview

The system consists of two main workflows:

**OrderWorkflow** is the parent workflow that orchestrates the entire order processing lifecycle. It performs the following steps in sequence: ReceiveOrder, ValidateOrder, waits for manual review approval, charges the payment, and then starts a child workflow for shipping. It supports signals for canceling orders and updating shipping addresses. The entire workflow must complete within 15 seconds.

**ShippingWorkflow** is a child workflow that handles shipping operations. It prepares the package and dispatches it to a carrier. This workflow runs on a separate task queue called "shipping-tq" to demonstrate queue isolation. If dispatch fails, it signals back to the parent workflow.

## Architecture

The workflow structure follows this pattern:

```
OrderWorkflow (order-tq)
  ├── ReceiveOrder Activity
  ├── ValidateOrder Activity
  ├── Manual Review Timer
  ├── ChargePayment Activity (idempotent)
  └── ShippingWorkflow (shipping-tq) [Child]
      ├── PreparePackage Activity
      └── DispatchCarrier Activity
```

## Project Structure

The project is organized as follows:

```
.
├── api.py                 # FastAPI endpoints for workflow management
├── workflows.py           # OrderWorkflow and ShippingWorkflow implementations
├── activities.py          # Temporal activities that call function stubs
├── functions.py           # Function stubs with flaky_call() for testing
├── database.py            # Database models and CRUD operations
├── worker.py              # Worker process for OrderWorkflow tasks
├── shipping_worker.py     # Worker process for ShippingWorkflow tasks
├── cli.py                 # Command-line interface for interacting with the API
├── docker-compose.yml     # Docker Compose configuration for services
├── migrations/
│   └── init.sql          # Database schema initialization script
├── tests/
│   └── test_workflows.py  # Integration tests using Temporal's test framework
├── requirements.txt       # Python dependencies
├── start.sh              # Convenience script to start all services
└── README.md             # This file
```

## Prerequisites

Before you begin, make sure you have the following installed:

- Python 3.8 or higher
- Docker Desktop (or Docker Engine) with Docker Compose
- PostgreSQL client libraries are handled automatically by Docker

## How to Start Temporal Server and Database

The easiest way to get everything running is using Docker Compose, which starts both the Temporal server and PostgreSQL database together.

First, make sure Docker is running on your machine. Then navigate to the project directory and run:

```bash
docker-compose up -d
```

This command starts three services in detached mode:
- Temporal server on port 7233
- Temporal UI on port 8088 (accessible at http://localhost:8088)
- PostgreSQL database on port 5432

Wait about 10 seconds for the services to fully initialize. You can verify they're running with:

```bash
docker-compose ps
```

All three services should show as "Up" in the status column.

### Initializing the Database

Once the services are up, you need to create the database tables. You have two options:

**Option 1: Using Python (recommended)**
```bash
python3 -c "from database import Database; db = Database(); db.create_tables(); print('Database initialized')"
```

**Option 2: Using the migration script**
```bash
psql -h localhost -U trellis -d trellis_db -f migrations/init.sql
```

The password for the PostgreSQL user "trellis" is "trellis" (as configured in docker-compose.yml).

After running either command, your database will have three tables: orders, payments, and events.

## How to Run Workers and Trigger Workflows

You need to start three processes: the API server and two worker processes. The workers poll Temporal for tasks and execute them.

### Quick Start: Using the Startup Script

The simplest way is to use the provided startup script:

```bash
chmod +x start.sh
./start.sh
```

This script automatically:
1. Starts Docker Compose services (if not already running)
2. Waits for services to be ready
3. Initializes the database tables
4. Starts the API server in the background
5. Starts both workers in the background

You'll see output with the process IDs and URLs for accessing the services.

### Manual Startup

If you prefer to start things manually or need more control, here's how:

**Terminal 1 - API Server:**
```bash
source venv/bin/activate  # if using virtual environment
python3 -m uvicorn api:app --host 0.0.0.0 --port 8000
```

The API server provides REST endpoints for managing workflows. Once it's running, you can access the interactive API documentation at http://localhost:8000/docs.

**Terminal 2 - Order Worker:**
```bash
source venv/bin/activate  # if using virtual environment
python3 worker.py
```

This worker listens to the "order-tq" task queue and processes OrderWorkflow tasks and their activities.

**Terminal 3 - Shipping Worker:**
```bash
source venv/bin/activate  # if using virtual environment
python3 shipping_worker.py
```

This worker listens to the "shipping-tq" task queue and processes ShippingWorkflow tasks and shipping-related activities.

All three processes need to be running for the system to work properly.

### Triggering a Workflow

Once everything is running, you can trigger a workflow in several ways:

**Using the CLI:**
```bash
python3 cli.py start order-123 payment-456 \
  --address '{"street": "123 Main St", "city": "San Francisco", "zip": "94102"}' \
  --amount 100.0
```

**Using curl:**
```bash
curl -X POST "http://localhost:8000/orders/order-123/start" \
  -H "Content-Type: application/json" \
  -d '{
    "payment_id": "payment-456",
    "address": {
      "street": "123 Main St",
      "city": "San Francisco",
      "zip": "94102"
    },
    "amount": 100.0
  }'
```

**Using the API documentation:**
Open http://localhost:8000/docs in your browser and use the interactive Swagger UI to test endpoints.

## How to Send Signals and Query/Inspect State

Signals allow you to interact with running workflows. The most common use cases are canceling an order or updating the shipping address before dispatch.

### Sending Signals

**Cancel an Order:**
```bash
# Using CLI
python3 cli.py cancel order-123

# Using curl
curl -X POST "http://localhost:8000/orders/order-123/signals/cancel"
```

**Update Shipping Address:**
```bash
# Using CLI
python3 cli.py update-address order-123 \
  --address '{"street": "456 New St", "city": "Oakland", "zip": "94601"}'

# Using curl
curl -X POST "http://localhost:8000/orders/order-123/signals/update-address" \
  -H "Content-Type: application/json" \
  -d '{"address": {"street": "456 New St", "city": "Oakland", "zip": "94601"}}'
```

**Approve Order (for manual review):**
```bash
# Using CLI
python3 cli.py approve order-123

# Using curl
curl -X POST "http://localhost:8000/orders/order-123/signals/approve"
```

### Querying Workflow State

The status endpoint provides comprehensive information about a workflow's current state, including the current step, retry counts, and recent errors.

```bash
# Using CLI
python3 cli.py status order-123

# Using curl
curl "http://localhost:8000/orders/order-123/status"
```

The response includes:
- Current workflow step (receive_order, validate_order, charge_payment, shipping, etc.)
- Workflow status flags (cancelled, address_updated, dispatch_failed)
- Retry counts per activity (if any retries occurred)
- Recent errors (last 5 errors from activity or workflow failures)
- Database order state
- Workflow completion status and result

### Inspecting State via Temporal UI

The Temporal UI provides a powerful interface for inspecting workflows. Open http://localhost:8088 in your browser and search for workflows by ID or type. You can:

- View the complete execution history
- See all activity attempts and retries
- Inspect timing information
- View workflow input and output
- Query workflow state in real-time

### Inspecting State via Database

All workflow state changes are persisted to the database. You can query the database directly:

```bash
psql -h localhost -U trellis -d trellis_db
```

Once connected, you can run queries like:

```sql
-- Check order status
SELECT id, state, created_at, updated_at FROM orders WHERE id = 'order-123';

-- View payment records
SELECT payment_id, order_id, status, amount, created_at FROM payments WHERE order_id = 'order-123';

-- See all events for an order (useful for debugging)
SELECT type, payload_json, ts FROM events WHERE order_id = 'order-123' ORDER BY ts;
```

## Schema/Migrations and Persistence Rationale

The system uses three main database tables to persist workflow state.

### Database Schema

**orders table:**
- `id` (VARCHAR PRIMARY KEY) - Unique order identifier
- `state` (VARCHAR) - Current order state (received, validated, paid, dispatched, etc.)
- `address_json` (JSONB) - Shipping address as JSON
- `created_at` (TIMESTAMP) - When the order was created
- `updated_at` (TIMESTAMP) - Last update timestamp

**payments table:**
- `payment_id` (VARCHAR PRIMARY KEY) - Unique payment identifier (used for idempotency)
- `order_id` (VARCHAR) - Reference to the order
- `status` (VARCHAR) - Payment status (charged, failed, etc.)
- `amount` (FLOAT) - Payment amount
- `created_at` (TIMESTAMP) - When the payment was created

**events table:**
- `id` (SERIAL PRIMARY KEY) - Auto-incrementing event ID
- `order_id` (VARCHAR) - Reference to the order
- `type` (VARCHAR) - Event type (order_received, payment_charged, etc.)
- `payload_json` (JSONB) - Event payload as JSON
- `ts` (TIMESTAMP) - Event timestamp

### Persistence Rationale

We persist workflow state to the database for several important reasons:

1. **Durability**: Workflow state survives worker crashes and restarts. Even if all workers go down, the database retains the current state of all orders.

2. **Idempotency**: The payments table uses payment_id as the primary key, enabling idempotent payment processing. If the same payment is attempted multiple times (due to retries), only the first attempt creates a record. Subsequent attempts return the existing record.

3. **Audit Trail**: The events table provides a complete history of what happened during workflow execution, which is invaluable for debugging and compliance.

4. **Query Capabilities**: Having data in SQL allows us to run complex queries, generate reports, and integrate with other systems that expect database access.

5. **Observability**: Database state can be inspected independently of Temporal, providing multiple ways to understand system behavior.

### Migrations

Database initialization is handled in two ways:

1. **SQLAlchemy automatic table creation**: The `Database.create_tables()` method uses SQLAlchemy's metadata to automatically create tables based on the model definitions in `database.py`.

2. **SQL migration script**: The `migrations/init.sql` file contains raw SQL that can be used to initialize the database. This is useful if you want to run migrations without Python dependencies.

Both approaches create the same schema. The SQL script also includes indexes for better query performance.

## Tests and How to Run Them

The project includes integration tests that use Temporal's testing framework. These tests create an isolated Temporal environment, so you don't need a running Temporal server to execute them.

### Running Tests

To run all tests:

```bash
pytest tests/ -v
```

The `-v` flag provides verbose output showing which tests pass or fail. You can also run a specific test file:

```bash
pytest tests/test_workflows.py -v
```

Or run a specific test function:

```bash
pytest tests/test_workflows.py::test_order_workflow_success -v
```

### Test Structure

The test suite includes:

- Tests for successful workflow completion
- Tests for cancellation signal handling
- Tests for shipping workflow execution
- Tests that verify idempotency behavior
- Tests that check error handling and retries

Tests use Temporal's `WorkflowEnvironment` which creates an in-memory Temporal server. This means tests run quickly and don't require Docker or external services to be running.

### Writing Additional Tests

If you want to add more tests, follow the pattern in `test_workflows.py`. The key is using the `temporal_environment` fixture which provides a clean Temporal environment for each test. You can start workflows, send signals, query state, and assert on results just like you would with a real Temporal server.

## Additional Useful Commands

Here are some additional commands you might find useful:

**Check if services are running:**
```bash
docker-compose ps
```

**View logs from Docker services:**
```bash
docker-compose logs temporal
docker-compose logs postgres
```

**Stop all services:**
```bash
docker-compose down
```

**Stop workers and API (if started manually):**
```bash
pkill -f "python.*worker.py"
pkill -f "python.*shipping_worker.py"
pkill -f "uvicorn api:app"
```

**Check what's running on port 8000:**
```bash
lsof -ti:8000
```

**View API health status:**
```bash
curl http://localhost:8000/health
```

**View all CLI commands:**
```bash
python3 cli.py --help
```

## Troubleshooting

If you encounter issues, here are common problems and solutions:

**Workflow not starting:**
Make sure all three processes are running: API server, order worker, and shipping worker. Check the worker logs to see if they're polling for tasks successfully.

**Database connection errors:**
Verify PostgreSQL is running with `docker-compose ps`. Check that the database was initialized with `create_tables()`. Ensure your `.env` file has the correct `DATABASE_URL`.

**Temporal connection errors:**
Verify the Temporal server is running with `docker-compose ps`. Check that the `TEMPORAL_HOST` in your environment matches the Docker service (usually `localhost:7233`).

**Port already in use:**
If port 8000 is already in use, either stop the existing process or modify the port in `api.py` and `cli.py`. The startup script automatically kills processes on port 8000 before starting.

**Workflow timeout:**
The workflow must complete within 15 seconds. If activities are taking too long, check the activity timeout settings in `workflows.py`. Activities have retry policies, so multiple attempts might be happening.

**Payment idempotency issues:**
If you see duplicate payment errors, check that `create_payment()` is properly handling the `IntegrityError` exception. The function should return the existing payment record if a duplicate is detected.

## Notes on Implementation

The 15-second workflow completion requirement means we set the manual review timer to 2 seconds (with auto-approval if no signal is received), leaving the rest of the time for the actual order processing activities.

All activities have retry policies configured with exponential backoff. This means if an activity fails, it will retry with increasing delays: 1 second, 2 seconds, 4 seconds, up to a maximum interval. The number of maximum attempts varies by activity, with payment activities having more attempts since they're critical.

The system is designed to handle transient failures gracefully. Activities that fail due to network issues or temporary service unavailability will automatically retry. Only persistent failures will cause the workflow to fail.

Database migrations are applied automatically when you call `create_tables()`. This uses SQLAlchemy's metadata reflection to create tables that match the model definitions. Alternatively, you can use the SQL script in `migrations/init.sql` for more control over the schema.
