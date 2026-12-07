# Lab 3: Introduction to Spark Streaming

This completed lab builds a Kafka to Spark Structured Streaming pipeline for
the supplied transaction dataset. It demonstrates streaming DataFrames,
micro-batch processing, JSON parsing, filtering, and output sinks.

## Pipeline

```text
CSV producer -> Kafka transactions topic -> Spark Structured Streaming -> sink
```

The Python producer validates 200 CSV rows and sends them as typed JSON events.
Spark reads Kafka's binary key and value columns, decodes the value with an
explicit schema, and keeps transactions whose amount is at least 100. The
threshold, topic, offsets, trigger, and sink can all be changed from the command
line.

## Completed Tasks

1. Start Kafka in Docker and run Spark in a Docker container.
2. Create and configure a `SparkSession`.
3. Read the Kafka topic as a streaming DataFrame.
4. Inspect the Kafka source and transformed schemas.
5. Convert message values from bytes to strings and parse their JSON fields.
6. Apply a numeric filter to the streaming DataFrame.
7. Write results to console, memory, or JSON sinks.
8. Use either continuous processing-time micro-batches or a finite
   `availableNow` trigger.

## Project Structure

```text
Spark-Streaming-Lab/
├── data/transactions.csv
├── kafka/producer.py
├── kafka/consumer.py
├── utils/schema.py
├── spark_kafka_stream.py
├── docker-compose.yml
├── requirements.txt
├── test_lab.py
└── RUNBOOK.md
```

## Quick Start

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

Start the Spark query:

```bash
docker compose run --rm --service-ports spark \
  /opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 \
  /app/spark_kafka_stream.py \
  --bootstrap-servers kafka:29092 \
  --min-amount 100 \
  --sink console
```

Publish the CSV events from another terminal:

```bash
source .venv/bin/activate
python kafka/producer.py --bootstrap-servers localhost:19092
```

See [RUNBOOK.md](RUNBOOK.md) for the debug consumer, finite JSON experiment,
verification commands, cleanup, and answers to the reflection questions.

## Results

- Input: 200 valid transaction events.
- Filter: `amount >= 100`.
- Expected filtered output: 166 events.
- Offline tests cover schema validation, error reporting, the supplied dataset,
  producer acknowledgements, the amount total, and the filter count.
- A real Docker integration run published and consumed 200 Kafka events, then
  produced 166 filtered records through Spark's JSON sink. See
  [integration_verification.log](integration_verification.log).

## Source

The exercise and dataset originate from
[nourbenali/Spark-Streaming](https://github.com/nourbenali/Spark-Streaming).
