"""Small Kafka consumer for inspecting the transaction topic."""

from __future__ import annotations

import argparse
import json
from typing import Optional, Sequence


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:19092")
    parser.add_argument("--topic", default="transactions")
    parser.add_argument("--group-id", default="transaction-debugger")
    parser.add_argument(
        "--max-messages",
        type=int,
        default=0,
        help="Stop after this many messages; 0 keeps listening.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    from kafka import KafkaConsumer

    args = build_argument_parser().parse_args(argv)
    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        key_deserializer=lambda value: value.decode("utf-8") if value else None,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )

    count = 0
    try:
        for message in consumer:
            print(
                json.dumps(
                    {
                        "partition": message.partition,
                        "offset": message.offset,
                        "key": message.key,
                        "value": message.value,
                    },
                    sort_keys=True,
                )
            )
            count += 1
            if args.max_messages and count >= args.max_messages:
                break
    finally:
        consumer.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
