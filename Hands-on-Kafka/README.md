# Hands-on Kafka

Completed version of the optional CLI lab from
[nourbenali/Hands-on-Kafka](https://github.com/nourbenali/Hands-on-Kafka).

This submission uses only Kafka command-line tools, as required. It covers
broker startup, topic creation and inspection, console production and
consumption, offset replay, consumer groups, partitions, and workload sharing.
No producer or consumer application code was added.

## Files

- `docker-compose.yml`: local single-broker Kafka environment.
- `transactions.csv`: original instructor dataset, unchanged.
- `CLI_NOTES.md`: commands, observed results, and reflection answers.
- `verification.log`: recorded output from the real Kafka experiment.
- `results/summary.json`: concise machine-readable results.

## Quick start

```bash
docker compose up -d --wait
docker compose exec -T kafka kafka-topics \
  --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic transactions --partitions 3 --replication-factor 1
```

See [CLI_NOTES.md](CLI_NOTES.md) for the complete exercise.
