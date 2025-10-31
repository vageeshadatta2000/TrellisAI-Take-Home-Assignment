.PHONY: help install start stop test clean

help:
	@echo "Available commands:"
	@echo "  make install    - Install Python dependencies"
	@echo "  make start      - Start all services (Temporal, DB, workers, API)"
	@echo "  make stop       - Stop all services"
	@echo "  make test       - Run tests"
	@echo "  make clean      - Clean up containers and volumes"

install:
	pip install -r requirements.txt

start:
	docker-compose up -d
	sleep 5
	python -c "from database import Database; db = Database(); db.create_tables(); print('Database initialized')"
	python -m uvicorn api:app --host 0.0.0.0 --port 8000 &
	python worker.py &
	python shipping_worker.py &

stop:
	docker-compose down
	pkill -f "python worker.py" || true
	pkill -f "python shipping_worker.py" || true
	pkill -f "uvicorn api:app" || true

test:
	pytest tests/ -v

clean:
	docker-compose down -v
	docker volume prune -f

