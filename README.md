# Data Lake and Streaming

Four streaming labs: a Python queue-based pipeline, a Kafka pipeline using
CSV and JSON, a Kafka to Spark Structured Streaming pipeline, and an advanced
Spark lab covering validation, watermarks and event-time windows. Each folder
includes the exercise, code, tests and notes on how to run it.

## Assignments

### 1. Python Streaming

[Code and exercise](Python-Streaming-Lab/) |
[Runbook](Python-Streaming-Lab/RUNBOOK.md)

The producer reads transactions one at a time. The consumer receives them
through a queue and keeps a running count and total. They run in separate
threads and stop when the file ends or processing fails.

- Dataset: 200 transactions; total amount: 52,761.57.
- Verification: three regression tests, including ordered processing,
  cancellation on invalid input, and empty/missing input.
- Dependencies: Python standard library.

```bash
cd Python-Streaming-Lab
python3 pipeline.py
python3 -B -m unittest -v
```

### 2. Kafka Streaming

[Code and exercise](Kafka-Streaming-Lab/) |
[Runbook](Kafka-Streaming-Lab/RUNBOOK.md)

This lab sends the same transaction data through Kafka, first as CSV and then
as JSON. The experiments compare replay, consumer groups and partition order,
then add validation and route records to raw, filtered and error topics.

- Clean input: 200 valid events; 166 meet the amount >= 100 filter.
- Dirty input: 14 rows; 6 valid, 8 rejected, and 3 meet the filter.
- Two consumers: 12/0 messages with one partition, then 8/4 after expanding
  the topic to three partitions.
- Verification: seven offline tests, seven recorded integration checks, and
  focused real-broker checks for malformed payloads.
- Tested environment: Python 3.9.6 and Apache Kafka 3.9.1 on Docker Desktop.
- Required runtime for the Kafka assignment: Python 3.9. The retained
  `kafka-python==2.0.2` dependency does not import on Python 3.14; newer
  Python versions are not supported by this submission.

```bash
cd Kafka-Streaming-Lab
python3.9 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
docker compose -f docker_compose.yml up -d --wait
python setup_topics.py
python -B -m unittest -v
```

See the runbook for producer/consumer commands and replay experiments.

### 3. Spark Streaming

[Code and exercise](Spark-Streaming-Lab/) |
[Runbook](Spark-Streaming-Lab/RUNBOOK.md)

This lab connects Spark Structured Streaming to Kafka. The Python producer
validates the supplied CSV and publishes typed JSON events. Spark parses the
streaming DataFrame, filters transactions by amount, and writes the result to
console, memory, or JSON sinks.

- Input: 200 valid transaction events.
- Filter: 166 events have an amount of at least 100.
- Streaming modes: continuous processing-time micro-batches and finite
  `availableNow` processing.
- Verification: four offline tests and a real Docker run that published and
  consumed 200 Kafka events and wrote 166 filtered Spark results.

```bash
cd Spark-Streaming-Lab
python3.9 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 -B -m unittest -v
```

See the runbook for the Kafka and Spark Docker commands and the completed
reflection questions.

### 4. Advanced Spark Structured Streaming

[Code and exercise](Advanced-Spark-Structured-Streaming-Lab/) |
[Runbook](Advanced-Spark-Structured-Streaming-Lab/RUNBOOK.md) |
[Lab notes](Advanced-Spark-Structured-Streaming-Lab/LAB_NOTES.md)

This lab publishes the original dirty event payloads to Kafka and validates
them in Spark. Valid and invalid records are separated with explicit rejection
reasons before applying a 10-minute watermark and three event-time windows.

- Input: 1,000 original payloads; 85 valid and 915 invalid.
- Windows: 5-minute tumbling, 5-minute/1-minute sliding, and 2-minute session.
- Verification: four offline tests and a real Docker run of all four Spark
  queries using separate checkpoints and JSON outputs.

```bash
cd Advanced-Spark-Structured-Streaming-Lab
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python3 -B -m unittest -v
```

See the runbook for the Kafka and Spark commands and the lab notes for the
watermark, late-data and window analysis.

## Recorded Results

- [Python regression tests](Python-Streaming-Lab/verification.log)
- [Kafka offline tests](Kafka-Streaming-Lab/offline_verification.log)
- [Kafka integration results](Kafka-Streaming-Lab/results/20261130-083703/summary.json)
- [Payload regression results](Kafka-Streaming-Lab/results/payload-review/summary.json)
- [Spark offline verification](Spark-Streaming-Lab/verification.log)
- [Spark integration verification](Spark-Streaming-Lab/integration_verification.log)
- [Advanced Spark offline verification](Advanced-Spark-Structured-Streaming-Lab/verification.log)
- [Advanced Spark integration verification](Advanced-Spark-Structured-Streaming-Lab/integration_verification.log)
- [Advanced Spark result summary](Advanced-Spark-Structured-Streaming-Lab/results/summary.json)

Each results folder contains a summary and the producer/consumer logs.
The payload tests cover the later fix for handling malformed messages.

## Sources

The exercises and supplied datasets originate from the instructor repositories:

- [nourbenali/Python-Streaming-Lab](https://github.com/nourbenali/Python-Streaming-Lab)
- [nourbenali/Kafka-Streaming](https://github.com/nourbenali/Kafka-Streaming)
- [nourbenali/Spark-Streaming](https://github.com/nourbenali/Spark-Streaming)
- [nourbenali/Advanced-Spark-Structured-Streaming](https://github.com/nourbenali/Advanced-Spark-Structured-Streaming)
