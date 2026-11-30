"""Preserve all rows in raw, route valid high-value events and invalid rows."""

import json
import sys
import time
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lab_common import check_delay, emit, producer, producer_args, records, send, to_event


def main():
    parser = producer_args(__doc__, "transactions-json-raw")
    parser.add_argument("--filtered-topic", default="transactions-json-filtered")
    parser.add_argument("--errors-topic", default="transactions-json-errors")
    parser.add_argument("--min-amount", type=Decimal, default=Decimal("100"))
    parser.add_argument("--schema-version", type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    check_delay(args.delay)
    if not args.min_amount.is_finite():
        parser.error("min-amount must be finite")
    seen = set()
    counts = dict(raw=0, valid=0, filtered=0, rejected=0)
    client = producer()
    try:
        for row in records(args.file):
            error = None
            try:
                event = to_event(row, args.schema_version)
                if event["transaction_id"] in seen:
                    raise ValueError("duplicate transaction_id within this input run")
                seen.add(event["transaction_id"])
            except ValueError as exc:
                error = str(exc)
                event = dict(schema_version=args.schema_version, raw=row, validation_error=error)
            value = json.dumps(event, allow_nan=False).encode("utf-8")
            key = str(event["user_id"]).encode("utf-8") if not error else None
            send(client, args.topic, value, key, args.partition)
            counts["raw"] += 1
            if error:
                send(client, args.errors_topic, value)
                counts["rejected"] += 1
            else:
                counts["valid"] += 1
                if Decimal(event["amount"]) >= args.min_amount:
                    send(client, args.filtered_topic, value, key)
                    counts["filtered"] += 1
            time.sleep(args.delay)
    finally:
        client.close(timeout=20)
    emit(action="summary", **counts)


if __name__ == "__main__":
    main()
