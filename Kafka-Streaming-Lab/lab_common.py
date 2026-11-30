"""Shared Kafka plumbing and explicit transaction schema for both labs."""

import argparse
import csv
import io
import json
import math
import time
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.structs import OffsetAndMetadata

ROOT = Path(__file__).resolve().parent
FIELDS = ["transaction_id", "user_id", "amount", "timestamp"]


def emit(**values):
    print(json.dumps(values, ensure_ascii=True, allow_nan=False), flush=True)


def records(path):
    with open(path, newline="", encoding="utf-8-sig") as stream:
        reader = csv.reader(stream)
        if next(reader, None) != FIELDS:
            raise ValueError(f"Expected CSV header {FIELDS}")
        for row in reader:
            if row:
                yield row


def csv_text(row):
    buffer = io.StringIO(newline="")
    csv.writer(buffer, lineterminator="\n").writerow(row)
    return buffer.getvalue()[:-1]


def to_event(row, version=1):
    if len(row) != len(FIELDS):
        raise ValueError("expected four fields")
    event = dict(zip(FIELDS, row))
    try:
        event["transaction_id"] = int(event["transaction_id"])
        event["user_id"] = int(event["user_id"])
        amount = Decimal(event["amount"])
    except (ValueError, InvalidOperation) as exc:
        raise ValueError("invalid ID or amount") from exc
    try:
        if not amount.is_finite() or amount < 0 or amount != amount.quantize(Decimal("0.01")):
            raise ValueError("amount must be finite, non-negative and have at most two decimals")
    except InvalidOperation as exc:
        raise ValueError("amount outside supported decimal precision") from exc
    event["amount"] = format(amount, ".2f")
    event["schema_version"] = version
    if version == 2:
        event["currency"] = "EUR"
    validate_event(event)
    return event


def validate_event(event):
    if not isinstance(event, dict):
        raise ValueError("event must be a JSON object")
    if "validation_error" in event:
        raise ValueError(event["validation_error"])
    version = event.get("schema_version")
    if type(version) is not int or version not in (1, 2):
        raise ValueError("unsupported schema_version")
    for field in ("transaction_id", "user_id"):
        if type(event.get(field)) is not int or event[field] <= 0:
            raise ValueError(f"{field} must be a positive integer")
    amount = event.get("amount")
    if not isinstance(amount, str):
        raise ValueError("amount must be a decimal string")
    try:
        number = Decimal(amount)
        if not number.is_finite() or number < 0 or number != number.quantize(Decimal("0.01")):
            raise ValueError("invalid amount")
    except InvalidOperation as exc:
        raise ValueError("invalid amount") from exc
    timestamp = event.get("timestamp")
    if not isinstance(timestamp, str):
        raise ValueError("timestamp must be a string")
    try:
        parsed = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
    except ValueError as exc:
        raise ValueError("timestamp must use YYYY-MM-DD HH:MM:SS") from exc
    if parsed.strftime("%Y-%m-%d %H:%M:%S") != timestamp:
        raise ValueError("timestamp must use YYYY-MM-DD HH:MM:SS")
    return event


def producer():
    return KafkaProducer(bootstrap_servers="localhost:9092", acks="all", retries=3,
                         max_in_flight_requests_per_connection=1,
                         max_block_ms=10000, request_timeout_ms=10000)


def send(client, topic, value, key=None, partition=None):
    metadata = client.send(topic, value=value, key=key, partition=partition).get(timeout=20)
    emit(action="sent", topic=metadata.topic, partition=metadata.partition, offset=metadata.offset)


def producer_args(description, default_topic):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--file", type=Path, default=ROOT / "csv_lab/data/transactions.csv")
    parser.add_argument("--topic", default=default_topic)
    parser.add_argument("--delay", type=float, default=0.1)
    parser.add_argument("--partition", type=int)
    return parser


def check_delay(delay):
    if not math.isfinite(delay) or delay < 0:
        raise ValueError("delay must be finite and non-negative")


def consume(json_mode=False):
    parser = argparse.ArgumentParser(description="Consume events and commit processed offsets")
    parser.add_argument("--topic", default="transactions-json-raw" if json_mode else "transactions-csv")
    parser.add_argument("--group", default="json-lab" if json_mode else "csv-lab")
    parser.add_argument("--client-id", default="lab-consumer")
    parser.add_argument("--max-messages", type=int, default=0)
    parser.add_argument("--idle-seconds", type=float, default=30)
    args = parser.parse_args()
    check_delay(args.idle_seconds)
    if args.max_messages < 0:
        parser.error("max-messages must be non-negative")
    client = KafkaConsumer(args.topic, bootstrap_servers="localhost:9092", group_id=args.group,
                           client_id=args.client_id, auto_offset_reset="earliest",
                           enable_auto_commit=False)
    count = 0
    last_activity = time.monotonic()
    try:
        while not args.max_messages or count < args.max_messages:
            batch = client.poll(timeout_ms=500, max_records=1)
            if not batch:
                if args.idle_seconds and time.monotonic() - last_activity >= args.idle_seconds:
                    break
                continue
            for messages in batch.values():
                for message in messages:
                    last_activity = time.monotonic()
                    status, error = "accepted", None
                    value = None if message.value is None else message.value.decode("utf-8", errors="replace")
                    raw_value = value
                    try:
                        if message.value is None:
                            raise ValueError("tombstone is not a transaction event")
                        value = message.value.decode("utf-8")
                        if json_mode:
                            value = json.loads(value)
                            validate_event(value)
                            # Python accepts NaN/Infinity in JSON, including extra fields.
                            # Reject them here so logging cannot terminate the consumer.
                            json.dumps(value, allow_nan=False)
                    except (ValueError, UnicodeError) as exc:
                        status, error = "rejected", str(exc)
                        value = raw_value
                    emit(action="consumed", client=args.client_id, topic=message.topic,
                         partition=message.partition, offset=message.offset,
                         status=status, error=error, value=value)
                    # Commit only the message just handled, never unseen prefetched records.
                    client.commit({TopicPartition(message.topic, message.partition):
                                   OffsetAndMetadata(message.offset + 1, "")})
                    count += 1
    finally:
        client.close()
    emit(action="finished", count=count)
