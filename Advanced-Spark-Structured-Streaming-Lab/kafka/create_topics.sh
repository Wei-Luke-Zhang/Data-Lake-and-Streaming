#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="$(cd "$(dirname "$0")" && pwd)/docker-compose.yml"

docker compose -f "$COMPOSE_FILE" exec -T kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic sensor-events \
  --partitions 3 \
  --replication-factor 1
