# Advanced Spark Structured Streaming Runbook

## Setup

Run all commands from `Advanced-Spark-Structured-Streaming-Lab`:

```bash
python3.9 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

docker compose -f kafka/docker-compose.yml up -d kafka --wait
bash kafka/create_topics.sh
```

Kafka is exposed as `localhost:19093` to the host and `kafka:29092` to Spark
inside Docker. The non-default host port lets this lab run without colliding
with the earlier Kafka exercises.

## Publish the original data

```bash
python kafka/producer.py \
  --bootstrap-servers localhost:19093 \
  --topic sensor-events \
  --interval 0
```

The producer treats each line as an opaque payload. It publishes all 1,000
lines, including malformed JSON, so the input file is never cleaned in place.

## Reproducible finite experiment

Before rerunning, move any previous runtime state aside so old checkpoints do
not reuse prior offsets:

```bash
test ! -d .runtime || mv .runtime ".runtime-$(date +%Y%m%d%H%M%S)"
```

Run invalid-record routing and all three windows:

```bash
docker compose -f kafka/docker-compose.yml run --rm spark \
  /opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 \
  /app/spark/streaming_app.py \
  --bootstrap-servers kafka:29092 \
  --topic sensor-events \
  --starting-offsets earliest \
  --watermark '10 minutes' \
  --query all \
  --sink json \
  --output-root /app/.runtime/output \
  --checkpoint-root /app/.runtime/checkpoints \
  --trigger available-now
```

The query names are `invalid`, `tumbling`, `sliding`, and `session`. Each has a
separate output and checkpoint directory.

## Continuous console experiment

To inspect one query while events arrive, start Spark before the producer:

```bash
docker compose -f kafka/docker-compose.yml run --rm --service-ports spark \
  /opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 \
  /app/spark/streaming_app.py \
  --bootstrap-servers kafka:29092 \
  --starting-offsets latest \
  --query tumbling \
  --sink console \
  --trigger processing-time \
  --processing-time '5 seconds'
```

Publish events in another terminal with a nonzero `--interval`. Stop the query
with `Ctrl-C`.

## Output modes

The recorded file experiments use `append` mode. It is supported by JSON sinks
and emits stateful window results only after the watermark passes the window or
session end. `update` can show intermediate tumbling and sliding results in a
console, but Spark does not support update mode for session-window aggregation.
`complete` rewrites the full state table and is not supported by the JSON file
sink. Separate append-mode files were therefore used for a consistent
comparison of all three window types.

## Verification

```bash
python3 -B -m unittest -v
python3 -m py_compile kafka/producer.py spark/schema.py \
  spark/streaming_app.py test_lab.py
docker compose -f kafka/docker-compose.yml config --quiet
shasum -a 256 data/events_dirty.json
```

The expected SHA-256 is
`9952ac2b195a9e23f9e90f5c13038a454400d7d202c002715183bf6d29d83780`.

## Cleanup

```bash
docker compose -f kafka/docker-compose.yml down -v
```
