# Assignment 2: Kafka Streaming

Source exercise: https://github.com/nourbenali/Kafka-Streaming

This assignment includes both CSV and JSON streaming, each with clean and dirty
input. The implementation uses the original transaction datasets. The supplied
`json_lab/2015-summary.json` is a different flight dataset; the transaction-schema
pipeline follows the lab's CSV-to-JSON task instead.

## Start

Open Docker Desktop. From this directory:

```bash
export PATH="/Applications/Docker.app/Contents/Resources/bin:$PATH"
docker compose -f docker_compose.yml up -d --wait
python3.9 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python setup_topics.py
```

Use Python 3.9 (tested with 3.9.6), not an arbitrary `python3` installation.
The retained `kafka-python==2.0.2` dependency fails to import on Python 3.14;
newer Python versions are not supported by this submission. Before reusing an
existing virtual environment, check `.venv/bin/python --version`. If it is not
3.9, create a fresh Python 3.9 environment instead.

Kafka 3.9.1 runs as a
single KRaft broker/controller, with port 9092 exposed only on localhost. Its
named volume retains messages across container restarts. Replication factor 1
is appropriate for this local exercise, not fault-tolerant production use.

## CSV: Produce and Consume

In terminal A:

```bash
.venv/bin/python csv_lab/consumer_csv.py --group csv-clean --idle-seconds 60
```

In terminal B:

```bash
.venv/bin/python csv_lab/producer_csv.py
```

The producer sends one CSV record per Kafka message, without the header. Quoting
preserves commas and embedded newlines. The consumer prints the raw record with
its topic, partition and offset, then commits the next offset. Dirty records are
preserved in this baseline; Kafka does not interpret their fields.

Repeat with dirty input:

```bash
.venv/bin/python csv_lab/producer_csv.py --file csv_lab/data/transactions_dirty.csv
```

## Offsets and Replay

Restarting with the same group resumes from the committed offsets. To read the
retained history from the beginning, use a new group name:

```bash
.venv/bin/python csv_lab/consumer_csv.py --group csv-replay-1
```

`auto_offset_reset=earliest` applies only when the group has no usable committed
offset; it does not rewind a group that already consumed the data. Use a fresh
group name for each new replay. Messages are committed individually after
handling, so records fetched but not yet handled are not accidentally skipped.
An interruption between processing and committing can cause repeat processing.

## Consumer Groups and Ordering

`transactions-csv` has one partition for observing a single ordered sequence.
`transactions-csv-parallel` has three partitions for distributing work. Run two
consumers in separate terminals using the same group but different client IDs:

```bash
.venv/bin/python csv_lab/consumer_csv.py --topic transactions-csv-parallel --group csv-workers --client-id worker-1 --idle-seconds 120
.venv/bin/python csv_lab/consumer_csv.py --topic transactions-csv-parallel --group csv-workers --client-id worker-2 --idle-seconds 120
```

Then send data:

```bash
.venv/bin/python csv_lab/producer_csv.py --topic transactions-csv-parallel
```

A partition is assigned to one active member of a consumer group. With only one
partition, a second member has no partition to process. Three partitions allow
both workers to receive work; equal record counts are not guaranteed.

Kafka orders records within each partition, not across partitions. Inspect the
offsets separately by partition rather than treating combined worker output as
one global sequence. `--partition 0` on the producer forces a single partition
for comparison. JSON messages use `user_id` as their key to keep each user's
events together while the partition count remains fixed. Increasing partitions
may change key-to-partition mapping for subsequent messages.

The real-broker verification script increases a dedicated test topic from one
to three partitions and repeats the two-consumer experiment.

## JSON Schema and Routing

```bash
.venv/bin/python json_lab/producer_json.py
.venv/bin/python json_lab/consumer_json.py --group json-clean
.venv/bin/python json_lab/consumer_json.py --topic transactions-json-filtered --group json-filtered
```

Valid events have positive integer `transaction_id` and `user_id`, an exact
decimal-string `amount`, a `YYYY-MM-DD HH:MM:SS` timestamp, and integer
`schema_version`. Amounts must be non-negative, finite and expressible in cents.
The source timestamps have no timezone; the code does not invent one.

Topics:

| Topic | Partitions | Contents |
| --- | ---: | --- |
| transactions-json-raw | 3 | Every input row, converted or wrapped with its validation error |
| transactions-json-filtered | 3 | Valid, nonduplicate transactions with amount >= 100 |
| transactions-json-errors | 1 | Invalid rows and duplicate IDs, with the original fields and reason |

The threshold is configurable with `--min-amount`. Duplicate detection is scoped
to one producer run; it is not persistent deduplication across restarts.

For dirty input:

```bash
.venv/bin/python json_lab/producer_json.py --file csv_lab/data/transactions_dirty.csv
.venv/bin/python json_lab/consumer_json.py --topic transactions-json-errors --group json-errors
```

The consumer reports malformed JSON and invalid schemas as `rejected`, then
commits their offsets after printing the rejection. This prevents one bad event
from blocking all later events. Redirect output to a file when keeping evidence.

Raw and derived topic sends are individually acknowledged, not one atomic Kafka
transaction. A crash between them can leave a raw event without its derived
copy. Producer retries may also duplicate records. This lab does not provide an
exactly-once processing guarantee.

## Schema Evolution

```bash
.venv/bin/python json_lab/producer_json.py --schema-version 2
```

Version 2 adds `currency: "EUR"` as an illustrative optional field, not a claim
about the source dataset's currency. Consumers accept versions 1 and 2 and
ignore additional fields. Removing an optional field remains compatible;
removing a required field such as `timestamp` is rejected. Unsupported schema
versions are rejected. Replay with a fresh group lets the same validation logic
inspect historical events and their original errors.

## Checks and Evidence

The real-broker run on 2026-11-30 passed all seven integration checks. Evidence
is saved in [results/20261130-083703/summary.json](results/20261130-083703/summary.json),
with the individual producer and consumer logs in the same directory.

| Experiment | Observed result |
| --- | --- |
| Clean CSV | 200 messages, source order preserved, offsets 0 through 199 |
| Restart same group | 0 messages reprocessed after all 200 offsets were committed |
| New consumer group | All 200 retained messages replayed |
| Dirty CSV baseline | All 14 records preserved, including invalid fields |
| Clean JSON | 200 valid, 0 rejected, 166 with amount >= 100 |
| Dirty JSON | 6 valid, 8 rejected, 3 with amount >= 100 |
| Schema evolution and replay | Added/optional fields accepted; missing timestamp and malformed JSON rejected; same outcomes on replay |
| Two consumers, one partition | Message counts 12 and 0 |
| Same group after expansion to three partitions | Message counts 8 and 4, without reprocessing the first round |

Offsets increased within each partition in both group experiments, and each
partition's messages were handled by a single worker during the stable rounds.
The 8/4 split follows the test's even production across three partitions, of
which one worker owned two. It is not a guarantee of equal workload in general.

The eight dirty-input rejections were a missing amount, a nonnumeric user ID,
two invalid timestamp formats, a nonnumeric amount, a duplicate transaction ID,
a missing timestamp, and a truncated row. These decisions reject ambiguous
data rather than silently inventing missing values or dates.

```bash
.venv/bin/python -B -m unittest -v
.venv/bin/python -B verify_kafka.py
```

The offline tests cover CSV quoting, amounts, schema evolution, dirty rows and
precise offset commits. They also check that tombstones, invalid UTF-8 and
non-finite JSON values are rejected without blocking the next valid event.
The integration script uses a real broker and isolated
`coursework-check-*` topics. It saves producer/consumer logs and `summary.json`
under `results/<run-id>/`, leaving test topics available for inspection. Reuse
the saved results when the inputs and implementation have not changed.

## Reflection

Kafka stores byte sequences, so it does not validate CSV columns or JSON fields.
CSV therefore needs an external agreement about column order and types. JSON
makes field names explicit and supports optional additions, but still requires
schema validation and compatibility rules. JSON alone does not fix bad data.

Offsets identify positions within a partition and let consumer groups resume
independently. Kafka's retained log also supports replay and debugging. It can
serve as an event source of truth only when retention, durability and publishing
rules are designed for that purpose; this single-broker lab is a demonstration.

## Stop

```bash
docker compose -f docker_compose.yml stop
```

This stops the broker while retaining its messages and volume.
