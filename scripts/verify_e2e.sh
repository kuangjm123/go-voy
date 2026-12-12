#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="deploy/docker-compose.yml"
PROFILE_ARGS=(--profile local-pg)

cleanup() {
  docker compose -f "$COMPOSE_FILE" "${PROFILE_ARGS[@]}" down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "[1/5] Starting stack with Docker built-in PostgreSQL + Redis..."
docker compose -f "$COMPOSE_FILE" "${PROFILE_ARGS[@]}" up -d --build

echo "[2/5] Waiting for control-plane /readyz and /healthz..."
for i in $(seq 1 30); do
  if curl -fsS http://127.0.0.1:18080/readyz >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
curl -fsS http://127.0.0.1:18080/healthz >/dev/null
curl -fsS http://127.0.0.1:18080/readyz >/dev/null

echo "[3/5] Verifying PostgreSQL schema migration..."
docker compose -f "$COMPOSE_FILE" "${PROFILE_ARGS[@]}" exec -T postgres \
  psql -U "${PG_USER:-aigw}" -d "${PG_DB:-aigw_ledger}" -c "\dt" | grep -q "usage_reports"

echo "[4/5] Verifying go-voy admin /server_info and /reporting..."
curl -fsS http://127.0.0.1:9901/server_info | grep -q "govoy-aigw-01"
curl -fsS http://127.0.0.1:9901/reporting >/dev/null

echo "[5/5] Verifying control-plane fail-fast on unreachable PostgreSQL DSN..."
if AIGW_POSTGRES_DSN="postgres://bad:bad@127.0.0.1:1/bad?sslmode=disable" \
   go run ./cmd/aigw-control-plane -c configs/control-plane.yaml >/dev/null 2>&1; then
  echo "ERROR: control-plane should have failed fast on bad DSN"
  exit 1
fi

echo "All Docker Compose E2E checks passed!"
