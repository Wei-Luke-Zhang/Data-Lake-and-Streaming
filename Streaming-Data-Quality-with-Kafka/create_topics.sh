#!/usr/bin/env bash
set -euo pipefail

bootstrap_server="${1:-kafka:29092}"

for topic in flights.raw flights.valid flights.invalid; do
  docker compose exec -T kafka kafka-topics \
    --bootstrap-server "$bootstrap_server" \
    --create --if-not-exists \
    --topic "$topic" --partitions 3 --replication-factor 1
done
