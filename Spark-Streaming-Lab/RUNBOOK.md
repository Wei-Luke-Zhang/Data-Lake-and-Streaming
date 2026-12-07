# Spark Streaming Lab Runbook

## Architecture

The host-side producer validates the supplied CSV and publishes JSON events to
Kafka. Spark reads the Kafka topic as a streaming DataFrame, decodes the JSON,
keeps transactions whose `amount` is at least the configured threshold, and
writes them to a console, memory, or JSON sink.

```text
transactions.csv -> Python producer -> Kafka -> Spark Structured Streaming -> sink
```

Kafka has two listeners: `localhost:19092` for host-side Python commands and
`kafka:29092` for Spark inside the Docker network.

## Setup

From `Spark-Streaming-Lab`:

```bash
python3.9 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

docker compose up -d kafka --wait
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create --if-not-exists \
  --topic transactions --partitions 3 --replication-factor 1
```

## Continuous console experiment

Start Spark first:

```bash
docker compose run --rm --service-ports spark \
  /opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 \
  /app/spark_kafka_stream.py \
  --bootstrap-servers kafka:29092 \
  --topic transactions \
  --starting-offsets earliest \
  --min-amount 100 \
  --sink console
```

In another terminal, publish the events gradually:

```bash
source .venv/bin/activate
python kafka/producer.py \
  --bootstrap-servers localhost:19092 \
  --topic transactions \
  --interval 0.05
```

Spark prints each micro-batch. Stop the continuous query with `Ctrl-C`.

## Debug consumer

This verifies the Kafka input independently of Spark:

```bash
python kafka/consumer.py \
  --bootstrap-servers localhost:19092 \
  --topic transactions \
  --group-id transaction-debugger \
  --max-messages 10
```

## Finite JSON experiment

After publishing the data, process the currently available records and exit:

```bash
rm -rf .runtime/output .runtime/checkpoint
docker compose run --rm spark \
  /opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 \
  /app/spark_kafka_stream.py \
  --bootstrap-servers kafka:29092 \
  --starting-offsets earliest \
  --min-amount 100 \
  --sink json \
  --output /app/.runtime/output \
  --checkpoint /app/.runtime/checkpoint \
  --trigger available-now
```

The supplied dataset has 200 records. With `--min-amount 100`, 166 records are
written. Runtime output and checkpoints are intentionally ignored by Git.

## Offline verification

```bash
python3 -B -m unittest -v
python3 -m py_compile kafka/producer.py kafka/consumer.py \
  spark_kafka_stream.py utils/schema.py test_lab.py
docker compose config --quiet
```

## Reflection answers

**How is Spark Streaming different from a Kafka consumer?** A basic Kafka
consumer retrieves and handles messages directly. Spark provides a distributed
DataFrame execution engine, micro-batches, transformations, and managed sinks.

**What role does Kafka play?** Kafka is the durable event transport. It keeps
ordered records per partition and lets producers and processors run separately.

**What role does Spark play?** Spark parses, filters, and writes the events. In
this experiment it retains transactions with an amount of at least 100.

**Why separate storage from computation?** Kafka can retain and replay events
while Spark applications are restarted, scaled, or changed independently.

## Cleanup

```bash
docker compose down -v
```

