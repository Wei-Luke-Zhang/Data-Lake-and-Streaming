"""Publish the supplied transaction CSV as JSON events to Kafka."""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Iterable, Mapping, Optional, Sequence


LAB_ROOT = Path(__file__).resolve().parents[1]
if str(LAB_ROOT) not in sys.path:
    sys.path.insert(0, str(LAB_ROOT))

from utils.schema import iter_transactions, transaction_to_json  # noqa: E402


DEFAULT_DATA = LAB_ROOT / "data" / "transactions.csv"


def create_producer(bootstrap_servers: str):
    """Create the Kafka client lazily so offline tests need no broker package."""
    from kafka import KafkaProducer

    return KafkaProducer(bootstrap_servers=bootstrap_servers, acks="all", retries=5)


def publish_transactions(
    producer,
    transactions: Iterable[Mapping[str, object]],
    topic: str,
    interval: float = 0.0,
) -> int:
    """Publish each transaction and wait for broker acknowledgement."""
    count = 0
    for transaction in transactions:
        producer.send(
            topic,
            key=str(transaction["user_id"]).encode("utf-8"),
            value=transaction_to_json(transaction).encode("utf-8"),
        ).get(timeout=10)
        count += 1
        if interval:
            time.sleep(interval)
    producer.flush()
    return count


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:19092")
    parser.add_argument("--topic", default="transactions")
    parser.add_argument("--input", type=Path, default=DEFAULT_DATA)
    parser.add_argument(
        "--interval",
        type=float,
        default=0.05,
        help="Seconds to wait between events; use 0 for immediate publishing.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_argument_parser().parse_args(argv)
    producer = create_producer(args.bootstrap_servers)
    try:
        count = publish_transactions(
            producer,
            iter_transactions(args.input),
            args.topic,
            args.interval,
        )
    finally:
        producer.close()
    print(f"Published {count} transaction(s) to {args.topic}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
