"""Publish credit-card events to Kafka, optionally injecting a controlled drift."""

import argparse
import csv
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from model.model import FEATURE_NAMES


def load_rows(path: Path, limit: int = 0) -> List[Dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as stream:
        rows = list(csv.DictReader(stream))
    return rows[:limit] if limit else rows


def event_from_row(
    row: Dict[str, str], index: int, drifted: bool, amount_multiplier: float
) -> Dict[str, Any]:
    event_time = datetime(2025, 1, 1, tzinfo=timezone.utc) + timedelta(
        seconds=float(row["Time"])
    )
    event: Dict[str, Any] = {
        "event_id": "creditcard-{:06d}".format(index),
        "event_time": event_time.isoformat(),
        "label": int(row["Class"]),
        "drifted": drifted,
    }
    for name in FEATURE_NAMES:
        event[name] = float(row[name])
    if drifted:
        event["Amount"] *= amount_multiplier
        event["V4"] += 2.5
    return event


def run(args: argparse.Namespace) -> Dict[str, int]:
    from kafka import KafkaProducer

    rows = load_rows(args.data, args.limit)
    drift_start = int(len(rows) * args.drift_after) if args.drift_after >= 0 else len(rows)
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_server,
        acks="all",
        retries=5,
        linger_ms=20,
    )
    counts = {"published": 0, "drifted": 0, "fraud_labels": 0}
    try:
        for index, row in enumerate(rows):
            drifted = index >= drift_start
            event = event_from_row(row, index, drifted, args.amount_multiplier)
            producer.send(
                args.topic,
                key=event["event_id"].encode("utf-8"),
                value=json.dumps(event, sort_keys=True).encode("utf-8"),
            )
            counts["published"] += 1
            counts["drifted"] += int(drifted)
            counts["fraud_labels"] += event["label"]
            if args.delay:
                time.sleep(args.delay)
        producer.flush(timeout=60)
    finally:
        producer.close()
    print(json.dumps(counts, sort_keys=True))
    return counts


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", default="localhost:19096")
    parser.add_argument("--topic", default="creditcard-events")
    parser.add_argument("--data", type=Path, default=Path("data/creditcard_sample.csv"))
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--delay", type=float, default=0.0)
    parser.add_argument(
        "--drift-after",
        type=float,
        default=0.5,
        help="Fraction of records before controlled drift; negative disables drift.",
    )
    parser.add_argument("--amount-multiplier", type=float, default=6.0)
    return parser


if __name__ == "__main__":
    run(build_parser().parse_args())
