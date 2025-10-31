#!/bin/bash
# Start script for Temporal server, database, and workers

set -e

# Activate virtual environment if it exists
if [ -d "venv" ]; then
    source venv/bin/activate
fi

echo "Starting Temporal and PostgreSQL with Docker Compose..."
docker-compose up -d

echo "Waiting for services to be ready..."
sleep 10

echo "Running database migrations..."
python3 -c "from database import Database; db = Database(); db.create_tables(); print('Database tables created')"

# Check if port 8000 is already in use and kill existing process
if lsof -ti:8000 > /dev/null 2>&1; then
    echo "Port 8000 is already in use. Killing existing process..."
    kill $(lsof -ti:8000) 2>/dev/null || true
    sleep 2
fi

echo "Starting API server in background..."
python3 -m uvicorn api:app --host 0.0.0.0 --port 8000 &
API_PID=$!

echo "Starting order worker in background..."
python3 worker.py &
WORKER_PID=$!

echo "Starting shipping worker in background..."
python3 shipping_worker.py &
SHIPPING_WORKER_PID=$!

echo "Services started!"
echo "API: http://localhost:8000"
echo "API Docs: http://localhost:8000/docs"
echo "Temporal UI: http://localhost:8088"
echo ""
echo "Worker PIDs:"
echo "  API: $API_PID"
echo "  Order Worker: $WORKER_PID"
echo "  Shipping Worker: $SHIPPING_WORKER_PID"
echo ""
echo "To stop all services, run: docker-compose down && pkill -P $$"

wait

