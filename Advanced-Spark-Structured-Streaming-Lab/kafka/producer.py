"""Publish the original dirty event lines to Kafka without modifying them."""

from __future__ import annotations

import argparse
import time
from pathlib import Path
from typing import Iterable, Optional, Sequence


LAB_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA = LAB_ROOT / "data" / "events_dirty.json"


def iter_payloads(path: Path) -> Iterable[str]:
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            yield line.rstrip("\r\n")


def create_producer(bootstrap_servers: str):
    from kafka import KafkaProducer

    return KafkaProducer(bootstrap_servers=bootstrap_servers, acks="all", retries=5)


def publish_payloads(producer, payloads: Iterable[str], topic: str, interval: float) -> int:
    count = 0
    for line_number, payload in enumerate(payloads, start=1):
        producer.send(
            topic,
            key=str(line_number).encode("utf-8"),
            value=payload.encode("utf-8"),
        ).get(timeout=10)
        count += 1
        if interval:
            time.sleep(interval)
    producer.flush()
    return count


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:19093")
    parser.add_argument("--topic", default="sensor-events")
    parser.add_argument("--input", type=Path, default=DEFAULT_DATA)
    parser.add_argument("--interval", type=float, default=0.01)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_argument_parser().parse_args(argv)
    producer = create_producer(args.bootstrap_servers)
    try:
        count = publish_payloads(
            producer,
            iter_payloads(args.input),
            args.topic,
            args.interval,
        )
    finally:
        producer.close()
    print(f"Published {count} original payload(s) to {args.topic}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
