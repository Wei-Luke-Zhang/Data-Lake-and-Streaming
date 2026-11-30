"""Focused regression tests for the course pipeline."""

import contextlib
import csv
import io
import tempfile
import time
import unittest
from decimal import Decimal, InvalidOperation
from pathlib import Path
from unittest.mock import patch

from consumer import Consumer
from pipeline import main


class PipelineTests(unittest.TestCase):
    def test_all_transactions_in_order(self):
        source = Path(__file__).with_name("transactions.csv")
        with source.open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        seen = []
        process = Consumer.process

        def record(consumer, event):
            seen.append(event["transaction_id"])
            process(consumer, event)

        with contextlib.redirect_stdout(io.StringIO()), patch.object(Consumer, "process", record):
            result = main(source, 0, 0)
        self.assertEqual(seen, [row["transaction_id"] for row in rows])
        self.assertEqual(result.count, len(rows))
        self.assertEqual(result.total, sum(Decimal(row["amount"]) for row in rows))
        self.assertEqual(result.q.unfinished_tasks, 0)

    def test_bad_amount_interrupts_producer_sleep(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "bad.csv"
            source.write_text("transaction_id,amount\n1,bad\n2,1.00\n")
            output = io.StringIO()
            start = time.monotonic()
            with contextlib.redirect_stdout(output), self.assertRaises(InvalidOperation):
                main(source, 5, 0)
            self.assertLess(time.monotonic() - start, 2)
            self.assertEqual(output.getvalue().count("[Producer] Sending:"), 1)

    def test_empty_and_missing_files(self):
        with tempfile.TemporaryDirectory() as directory, contextlib.redirect_stdout(io.StringIO()):
            source = Path(directory) / "empty.csv"
            source.write_text("transaction_id,amount\n")
            self.assertEqual(main(source, 0, 0).count, 0)
            with self.assertRaises(FileNotFoundError):
                main(Path(directory) / "missing.csv", 0, 0)


if __name__ == "__main__":
    unittest.main()
