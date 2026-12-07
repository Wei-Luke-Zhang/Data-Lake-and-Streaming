# Lab 4: Advanced Spark Structured Streaming

This completed lab processes the instructor's original dirty event stream with
Kafka and Spark Structured Streaming. It separates valid and invalid records,
uses event time with a 10-minute watermark, and compares tumbling, sliding, and
session windows.

## Architecture

```text
events_dirty.json -> Kafka -> explicit Spark schema -> validation
                                                   |-> rejected JSON + reason
                                                   |-> valid event-time stream
                                                       |-> 5-minute tumbling
                                                       |-> 5/1-minute sliding
                                                       `-> 2-minute sessions
```

The producer deliberately sends every original line unchanged, including
malformed JSON. Validation belongs to the streaming application, so a bad
record cannot stop processing of later valid events.

## Validation Rules

A valid event must have:

- a `device_id` matching `sensor-<number>`;
- a parseable ISO event timestamp;
- a numeric temperature between -50 and 80;
- a recognized France or United States country label.

Every rejected event retains its original payload and one specific rejection
reason. Extra fields are ignored because they do not prevent the required
fields from being processed.

## Completed Requirements

- [x] Original 1,000-line input remains unmodified.
- [x] Invalid records are isolated while valid processing continues.
- [x] All aggregations use event time and the same 10-minute watermark.
- [x] Five-minute tumbling windows are implemented.
- [x] Five-minute sliding windows with a one-minute slide are implemented.
- [x] Session windows use a two-minute inactivity gap.
- [x] Each query has its own output and checkpoint directory.
- [x] Rejected and window output samples are saved in `results/`.
- [x] Watermark and output-mode behavior are explained in `LAB_NOTES.md`.

## Results

Spark classified 85 events as valid and 915 as invalid. The largest rejection
categories were missing device IDs, string-valued temperatures, and malformed
JSON. With append mode, Spark emitted 69 tumbling groups, 350 sliding groups,
and 70 sessions before the watermark boundary.

See [results/summary.json](results/summary.json) for the recorded counts and
[LAB_NOTES.md](LAB_NOTES.md) for the comparison and worked examples.

## Quick Start

```bash
python3.9 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

docker compose -f kafka/docker-compose.yml up -d kafka --wait
bash kafka/create_topics.sh
python kafka/producer.py --bootstrap-servers localhost:19093 --interval 0
```

Run all four Spark queries against the available Kafka data:

```bash
docker compose -f kafka/docker-compose.yml run --rm spark \
  /opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10 \
  /app/spark/streaming_app.py \
  --bootstrap-servers kafka:29092 \
  --watermark '10 minutes' \
  --query all \
  --sink json \
  --output-root /app/.runtime/output \
  --checkpoint-root /app/.runtime/checkpoints \
  --trigger available-now
```

Full commands, continuous mode, verification, and cleanup are documented in
[RUNBOOK.md](RUNBOOK.md).

## Source

The exercise and unmodified dataset originate from
[nourbenali/Advanced-Spark-Structured-Streaming](https://github.com/nourbenali/Advanced-Spark-Structured-Streaming).
