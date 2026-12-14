# Data Lake and Streaming

All five required streaming labs and both optional extra-credit labs. The work
progresses from Python queues and Kafka fundamentals to Spark event-time
processing, streaming machine learning, CLI experiments, and Kafka data-quality
routing. Each folder includes the completed exercise, verification evidence,
and notes on how to run it.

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

### 5. Machine Learning in Streaming

[Code and exercise](Machine-Learning-in-Streaming/) |
[Runbook](Machine-Learning-in-Streaming/RUNBOOK.md) |
[Lab notes](Machine-Learning-in-Streaming/LAB_NOTES.md)

This lab trains a fraud model offline, applies it to Kafka events in Spark, flags
event anomalies, and monitors windowed model behavior for drift.

- Sample: 2,100 credit-card records, including 100 fraud cases.
- Holdout results: ROC-AUC 0.944 and recall 0.80.
- Integration: 2,100 streaming predictions, 441 anomalies, and 95 monitoring
  windows from three successful Spark queries.

## Optional Extra Credit

### 6. Hands-on Kafka

[CLI exercise and evidence](Hands-on-Kafka/) |
[Commands and reflections](Hands-on-Kafka/CLI_NOTES.md)

The Kafka CLI experiment covers topic inspection, partitions, offsets, replay,
and two consumers sharing a group. It contains no producer or consumer
application code, as required by the assignment.

### 7. Streaming Data Quality with Kafka

[Code and exercise](Streaming-Data-Quality-with-Kafka/) |
[Runbook](Streaming-Data-Quality-with-Kafka/RUNBOOK.md)

The consumer safely validates the 56 original dirty JSON lines and routes 34
valid and 22 invalid records to separate topics. The instructor's input and
empty producer file remain unchanged.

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
- [Streaming ML offline verification](Machine-Learning-in-Streaming/verification.log)
- [Streaming ML integration summary](Machine-Learning-in-Streaming/results/integration_summary.json)
- [Hands-on Kafka CLI verification](Hands-on-Kafka/verification.log)
- [Hands-on Kafka summary](Hands-on-Kafka/results/summary.json)
- [Kafka data-quality verification](Streaming-Data-Quality-with-Kafka/verification.log)
- [Kafka data-quality integration summary](Streaming-Data-Quality-with-Kafka/results/summary.json)

Each results folder contains a summary and the producer/consumer logs.
The payload tests cover the later fix for handling malformed messages.

## Sources

The exercises and supplied datasets originate from the instructor repositories:

- [nourbenali/Python-Streaming-Lab](https://github.com/nourbenali/Python-Streaming-Lab)
- [nourbenali/Kafka-Streaming](https://github.com/nourbenali/Kafka-Streaming)
- [nourbenali/Spark-Streaming](https://github.com/nourbenali/Spark-Streaming)
- [nourbenali/Advanced-Spark-Structured-Streaming](https://github.com/nourbenali/Advanced-Spark-Structured-Streaming)
- [nourbenali/Machine-Learning-in-Streaming](https://github.com/nourbenali/Machine-Learning-in-Streaming)
- [nourbenali/Hands-on-Kafka](https://github.com/nourbenali/Hands-on-Kafka)
- [nourbenali/Streaming-Data-Quality-with-Kafka](https://github.com/nourbenali/Streaming-Data-Quality-with-Kafka)
