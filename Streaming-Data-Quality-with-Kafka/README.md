# Streaming Data Quality with Kafka

Completed version of the optional course lab from
[nourbenali/Streaming-Data-Quality-with-Kafka](https://github.com/nourbenali/Streaming-Data-Quality-with-Kafka).

The original newline-delimited input is published unchanged to `flights.raw`.
`consumer.py` safely parses each message, validates its schema and types, cleans
valid country names, and routes the result to `flights.valid` or
`flights.invalid`. Invalid output retains the original payload, explicit errors,
and Kafka source metadata so bad data remains diagnosable.

## Quality rules

- The payload must be a UTF-8 JSON object.
- `ORIGIN_COUNTRY_NAME` and `DEST_COUNTRY_NAME` must be non-empty strings.
- `count` must be a non-negative JSON integer; numeric strings are rejected.
- Extra fields are removed from valid output.
- Country whitespace and capitalization are normalized only after validation.
- An output record is acknowledged before its input offset is committed.

The instructor's empty `producer.py` and `flights_summary.json` are preserved
byte-for-byte. The runbook uses Kafka's CLI producer to avoid modifying either
file.

## Verify

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -B -m unittest -v
docker compose config --quiet
```

See [RUNBOOK.md](RUNBOOK.md) for the real Kafka workflow and
`results/summary.json` for the recorded outcome.
