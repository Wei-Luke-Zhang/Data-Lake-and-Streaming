"""Create a deterministic, class-aware sample from the full credit-card dataset."""

import argparse
import csv
import random
from pathlib import Path
from typing import Dict, List


def reservoir_add(
    reservoir: List[Dict[str, str]], row: Dict[str, str], seen: int, limit: int, rng: random.Random
) -> None:
    if len(reservoir) < limit:
        reservoir.append(row)
        return
    replacement = rng.randrange(seen)
    if replacement < limit:
        reservoir[replacement] = row


def create_sample(
    source: Path, output: Path, normal_limit: int, fraud_limit: int, seed: int
) -> Dict[str, int]:
    rng = random.Random(seed)
    normal_rows: List[Dict[str, str]] = []
    fraud_rows: List[Dict[str, str]] = []
    seen = {"0": 0, "1": 0}

    with source.open(newline="", encoding="utf-8") as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames or "Class" not in reader.fieldnames:
            raise ValueError("source must contain the Kaggle credit-card schema")
        fieldnames = reader.fieldnames
        for row in reader:
            label = row["Class"]
            if label not in seen:
                raise ValueError("Class must be 0 or 1")
            seen[label] += 1
            target = normal_rows if label == "0" else fraud_rows
            limit = normal_limit if label == "0" else fraud_limit
            reservoir_add(target, row, seen[label], limit, rng)

    if len(normal_rows) < normal_limit or len(fraud_rows) < fraud_limit:
        raise ValueError("source does not contain enough rows for the requested sample")

    rows = normal_rows + fraud_rows
    rows.sort(key=lambda row: (float(row["Time"]), int(row["Class"])))
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=fieldnames,
            lineterminator="\n",
        )
        writer.writeheader()
        writer.writerows(rows)

    return {
        "rows": len(rows),
        "normal": len(normal_rows),
        "fraud": len(fraud_rows),
        "source_normal": seen["0"],
        "source_fraud": seen["1"],
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--output", type=Path, default=Path("data/creditcard_sample.csv"))
    parser.add_argument("--normal", type=int, default=2000)
    parser.add_argument("--fraud", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    return parser


if __name__ == "__main__":
    arguments = build_parser().parse_args()
    print(
        create_sample(
            arguments.source,
            arguments.output,
            arguments.normal,
            arguments.fraud,
            arguments.seed,
        )
    )
