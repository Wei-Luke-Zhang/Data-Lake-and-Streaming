# Runbook

## Start Kafka and create topics

```bash
docker compose up -d --wait
bash create_topics.sh
```

## Publish the original lines

The source is JSON Lines rather than one JSON array. This command sends exactly
one original line per Kafka message, including malformed lines:

```bash
docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:29092 --topic flights.raw < flights_summary.json
```

## Validate and route

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python consumer.py --max-messages "$(wc -l < flights_summary.json)"
```

The consumer commits each input offset only after Kafka acknowledges the routed
output. Malformed JSON, invalid UTF-8, missing fields, bad types, empty country
names, and negative counts become diagnostic messages on `flights.invalid`.

## Inspect output

```bash
docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 --topic flights.valid \
  --from-beginning --max-messages 10

docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 --topic flights.invalid \
  --from-beginning --max-messages 10
```

Use a new group when repeating an experiment, or delete and recreate the Kafka
volume. Stop without deleting retained messages with `docker compose stop`.
