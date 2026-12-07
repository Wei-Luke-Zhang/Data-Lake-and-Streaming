"""Validation helpers for transaction events used by Kafka and Spark."""

from __future__ import annotations

import csv
import json
from datetime import datetime
from pathlib import Path
from typing import Dict, Iterator, Mapping, Union


TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S"
REQUIRED_FIELDS = ("transaction_id", "user_id", "amount", "timestamp")
PathLike = Union[str, Path]


class TransactionValidationError(ValueError):
    """Raised when a CSV row cannot be converted to a transaction event."""


def parse_transaction(row: Mapping[str, object]) -> Dict[str, object]:
    """Validate and normalize one transaction row."""
    missing = [field for field in REQUIRED_FIELDS if not str(row.get(field, "")).strip()]
    if missing:
        raise TransactionValidationError(
            "missing required field(s): " + ", ".join(missing)
        )

    try:
        transaction_id = int(str(row["transaction_id"]).strip())
        user_id = int(str(row["user_id"]).strip())
        amount = float(str(row["amount"]).strip())
        timestamp = datetime.strptime(
            str(row["timestamp"]).strip(), TIMESTAMP_FORMAT
        )
    except (TypeError, ValueError) as exc:
        raise TransactionValidationError(f"invalid transaction row: {row}") from exc

    if transaction_id <= 0:
        raise TransactionValidationError("transaction_id must be positive")
    if user_id <= 0:
        raise TransactionValidationError("user_id must be positive")
    if amount < 0:
        raise TransactionValidationError("amount must be non-negative")

    return {
        "transaction_id": transaction_id,
        "user_id": user_id,
        "amount": amount,
        "timestamp": timestamp.strftime(TIMESTAMP_FORMAT),
    }


def iter_transactions(csv_path: PathLike) -> Iterator[Dict[str, object]]:
    """Yield validated transaction events from a CSV file."""
    path = Path(csv_path)
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise TransactionValidationError("CSV file has no header")

        missing_headers = [field for field in REQUIRED_FIELDS if field not in reader.fieldnames]
        if missing_headers:
            raise TransactionValidationError(
                "CSV header is missing: " + ", ".join(missing_headers)
            )

        for line_number, row in enumerate(reader, start=2):
            try:
                yield parse_transaction(row)
            except TransactionValidationError as exc:
                raise TransactionValidationError(
                    f"{path}:{line_number}: {exc}"
                ) from exc


def transaction_to_json(transaction: Mapping[str, object]) -> str:
    """Serialize an event with stable field order for reproducible messages."""
    return json.dumps(transaction, separators=(",", ":"), ensure_ascii=True)
