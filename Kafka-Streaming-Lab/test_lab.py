"""Offline schema, CSV, and consumer-offset regression tests."""

import contextlib
import csv
import io
import json
import sys
import unittest
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from lab_common import ROOT, consume, csv_text, records, to_event, validate_event


class SchemaTests(unittest.TestCase):
    def test_clean_data(self):
        events = [to_event(row) for row in records(ROOT / "csv_lab/data/transactions.csv")]
        self.assertEqual(len(events), 200)
        self.assertEqual(sum(Decimal(e["amount"]) for e in events), Decimal("52761.57"))
        self.assertEqual(sum(Decimal(e["amount"]) >= 100 for e in events), 166)

    def test_dirty_data(self):
        valid, rejected, seen = [], 0, set()
        for row in records(ROOT / "csv_lab/data/transactions_dirty.csv"):
            try:
                event = to_event(row)
                if event["transaction_id"] in seen:
                    raise ValueError("duplicate")
                seen.add(event["transaction_id"])
                valid.append(event)
            except ValueError:
                rejected += 1
        self.assertEqual((len(valid), rejected), (6, 8))
        self.assertEqual(sum(Decimal(e["amount"]) >= 100 for e in valid), 3)

    def test_schema_evolution(self):
        event = to_event(["1", "100", "1.23", "2024-01-01 10:00:00"], 2)
        event["optional_note"] = "compatible addition"
        validate_event(event)
        del event["currency"]
        validate_event(event)
        del event["timestamp"]
        with self.assertRaises(ValueError):
            validate_event(event)

    def test_malformed_amounts(self):
        for amount in ("", "NaN", "Infinity", "-1", "seven", "1.001", "1e100"):
            with self.subTest(amount=amount), self.assertRaises(ValueError):
                to_event(["1", "100", amount, "2024-01-01 10:00:00"])

    def test_csv_quoting(self):
        row = ["1", "100", "1,000", "line one\nline two"]
        self.assertEqual(next(csv.reader(io.StringIO(csv_text(row)))), row)

    def test_reject_and_commit_only_handled_offset(self):
        message = SimpleNamespace(topic="test", partition=0, offset=7, value=b"not JSON")
        client = MagicMock()
        client.poll.return_value = {"partition": [message]}
        output = io.StringIO()
        with patch("lab_common.KafkaConsumer", return_value=client), \
                patch.object(sys, "argv", ["consumer", "--max-messages", "1"]), \
                contextlib.redirect_stdout(output):
            consume(json_mode=True)
        self.assertEqual(json.loads(output.getvalue().splitlines()[0])["status"], "rejected")
        offsets = client.commit.call_args.args[0]
        self.assertEqual(next(iter(offsets.values())).offset, 8)
        client.close.assert_called_once()

    def test_bad_payloads_do_not_block_next_valid_event(self):
        valid = to_event(["1", "100", "1.23", "2024-01-01 10:00:00"])
        invalid_values = [None, b"\xff", json.dumps(dict(valid, extra=float("nan"))).encode(),
                          json.dumps(dict(valid, extra=float("inf"))).encode()]
        for bad in invalid_values:
            with self.subTest(payload=bad):
                client = MagicMock()
                client.poll.side_effect = [
                    {0: [SimpleNamespace(topic="test", partition=0, offset=0, value=bad)]},
                    {0: [SimpleNamespace(topic="test", partition=0, offset=1,
                                         value=json.dumps(valid).encode())]},
                ]
                output = io.StringIO()
                with patch("lab_common.KafkaConsumer", return_value=client), \
                        patch.object(sys, "argv", ["consumer", "--max-messages", "2"]), \
                        contextlib.redirect_stdout(output):
                    consume(json_mode=True)
                entries = [json.loads(line) for line in output.getvalue().splitlines()]
                self.assertEqual([e["status"] for e in entries[:-1]], ["rejected", "accepted"])
                self.assertEqual(client.commit.call_count, 2)
                self.assertEqual(next(iter(client.commit.call_args.args[0].values())).offset, 2)


if __name__ == "__main__":
    unittest.main()
