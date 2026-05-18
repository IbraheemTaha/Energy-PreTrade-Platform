#!/usr/bin/env bash
set -euo pipefail

echo "Energy Pre-Trade Data Intelligence Platform - Health Check"
echo ""

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

FAILED=0

check() {
  local name="$1"
  local cmd="$2"
  echo -n "$name... "
  if eval "$cmd" >/dev/null 2>&1; then
    echo -e "${GREEN}OK${NC}"
  else
    echo -e "${RED}FAILED${NC}"
    FAILED=$((FAILED + 1))
  fi
}

check "Docker" "command -v docker"
check "Docker Compose" "docker compose version"
check "API" "curl -fsS http://localhost:${FASTAPI_PORT:-8000}/health"
check "Dashboard" "curl -fsS http://localhost:${STREAMLIT_PORT:-8501}/_stcore/health"
check "Prometheus" "curl -fsS http://localhost:${PROMETHEUS_PORT:-9090}/-/healthy"
check "Grafana" "curl -fsS http://localhost:${GRAFANA_PORT:-3000}/api/health"
check "TimescaleDB" "docker compose exec -T timescaledb pg_isready -U ${POSTGRES_USER:-energy_user} -d ${POSTGRES_DB:-energy_db}"
check "Redpanda" "docker compose exec -T redpanda rpk cluster health"

if [ "$FAILED" -eq 0 ]; then
  echo -e "\n${GREEN}All checks passed.${NC}"
else
  echo -e "\n${YELLOW}$FAILED check(s) failed.${NC}"
  exit 1
fi
