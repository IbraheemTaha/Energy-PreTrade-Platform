-include .env
export

.PHONY: help setup build start stop restart logs ps health clean test

help:
	@echo "Energy Pre-Trade Data Intelligence Platform"
	@echo ""
	@echo "Commands:"
	@echo "  make setup   - Create .env if missing"
	@echo "  make build   - Build custom services"
	@echo "  make start   - Start the platform"
	@echo "  make stop    - Stop the platform"
	@echo "  make logs    - Follow logs"
	@echo "  make health  - Check main service health"
	@echo "  make clean   - Stop and delete volumes"

setup:
	@command -v docker >/dev/null 2>&1 || { echo "Docker not found."; exit 1; }
	@docker compose version >/dev/null 2>&1 || { echo "Docker Compose not found."; exit 1; }
	@if [ ! -f .env ]; then cp .env.example .env; echo "Created .env from .env.example"; else echo ".env already exists"; fi

build:
	docker compose build

start:
	docker compose up -d --build
	@echo "Platform started:"
	@echo "  API docs:     http://localhost:$${FASTAPI_PORT:-8000}/docs"
	@echo "  Dashboard:    http://localhost:$${STREAMLIT_PORT:-8501}"
	@echo "  Prometheus:   http://localhost:$${PROMETHEUS_PORT:-9090}"
	@echo "  Grafana:      http://localhost:$${GRAFANA_PORT:-3000}"

stop:
	docker compose down

restart:
	docker compose restart

logs:
	docker compose logs -f

ps:
	docker compose ps

health:
	@echo "API"
	@curl -sfo /dev/null http://localhost:$${FASTAPI_PORT:-8000}/health && echo "  OK" || echo "  FAILED"
	@echo "Dashboard"
	@curl -sfo /dev/null http://localhost:$${STREAMLIT_PORT:-8501}/_stcore/health && echo "  OK" || echo "  FAILED"
	@echo "Prometheus"
	@curl -sfo /dev/null http://localhost:$${PROMETHEUS_PORT:-9090}/-/healthy && echo "  OK" || echo "  FAILED"
	@echo "Grafana"
	@curl -sfo /dev/null http://localhost:$${GRAFANA_PORT:-3000}/api/health && echo "  OK" || echo "  FAILED"
	@echo "TimescaleDB"
	@docker compose exec -T timescaledb pg_isready -U $${POSTGRES_USER:-energy_user} -d $${POSTGRES_DB:-energy_db} >/dev/null 2>&1 && echo "  OK" || echo "  FAILED"

clean:
	docker compose down -v --remove-orphans

test:
	python -m compileall services
