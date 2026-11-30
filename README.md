# Data Lake and Streaming

Two completed coursework assignments covering Python streaming and Apache Kafka.
Each assignment contains its implementation, tests, original exercise material,
and an English runbook with design decisions and observed results.

## Assignments

### 1. Python Streaming

[Code and exercise](Python-Streaming-Lab/) |
[Runbook](Python-Streaming-Lab/RUNBOOK.md)

A CSV producer and consumer communicate through a thread-safe queue. The
pipeline processes events as they arrive, computes an exact monetary total,
and terminates when the input ends. A shared cancellation event stops the
producer promptly if processing fails.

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

CSV and JSON producers and consumers run against a real, local Kafka broker.
The assignment covers offsets, replay, consumer groups, partition ordering,
schema evolution, validation, and raw/filtered/error topic routing.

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

## Recorded Results

- [Python regression tests](Python-Streaming-Lab/verification.log)
- [Kafka offline tests](Kafka-Streaming-Lab/offline_verification.log)
- [Kafka integration results](Kafka-Streaming-Lab/results/20261130-083703/summary.json)
- [Payload regression results](Kafka-Streaming-Lab/results/payload-review/summary.json)

The integration logs are retained alongside their summaries. The original seven
integration results are reused; focused payload checks verify the later
consumer error-handling fix.

## Sources

The exercises and supplied datasets originate from the instructor repositories:

- [nourbenali/Python-Streaming-Lab](https://github.com/nourbenali/Python-Streaming-Lab)
- [nourbenali/Kafka-Streaming](https://github.com/nourbenali/Kafka-Streaming)

This repository contains completed implementations and experiment notes based
on those exercises. The two-assignment layout follows the course structure.
