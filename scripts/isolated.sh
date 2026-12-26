#!/usr/bin/env bash
# Run a command against a second copy of the stack, with its own containers,
# volumes and ports, so chaos and load tests leave your data alone.
#   scripts/isolated.sh docker compose up -d --build --wait
# COMPOSE_PROJECT_NAME picks which copy (default: meridian-bench).
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-meridian-bench}"
export POSTGRES_PORT=5533 REDPANDA_PORT=19192 INGEST_PORT=8100 API_PORT=8101
export KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19192
exec "$@"
