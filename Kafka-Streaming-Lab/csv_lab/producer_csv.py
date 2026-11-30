"""One CSV record becomes one Kafka message, including dirty records."""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lab_common import check_delay, csv_text, producer, producer_args, records, send


def main():
    args = producer_args(__doc__, "transactions-csv").parse_args()
    check_delay(args.delay)
    client = producer()
    try:
        for row in records(args.file):
            send(client, args.topic, csv_text(row).encode("utf-8"), partition=args.partition)
            time.sleep(args.delay)
    finally:
        client.close(timeout=20)


if __name__ == "__main__":
    main()
