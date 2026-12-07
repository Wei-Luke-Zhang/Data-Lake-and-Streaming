import json
import importlib.util
import tempfile
import unittest
from pathlib import Path

from utils.schema import (
    TransactionValidationError,
    iter_transactions,
    parse_transaction,
    transaction_to_json,
)


LAB_ROOT = Path(__file__).resolve().parent
PRODUCER_SPEC = importlib.util.spec_from_file_location(
    "lab_producer", LAB_ROOT / "kafka" / "producer.py"
)
if PRODUCER_SPEC is None or PRODUCER_SPEC.loader is None:
    raise RuntimeError("could not load the lab producer")
PRODUCER_MODULE = importlib.util.module_from_spec(PRODUCER_SPEC)
PRODUCER_SPEC.loader.exec_module(PRODUCER_MODULE)
publish_transactions = PRODUCER_MODULE.publish_transactions


class CompletedFuture:
    def get(self, timeout=None):
        return {"timeout": timeout}


class RecordingProducer:
    def __init__(self):
        self.messages = []
        self.flushed = False

    def send(self, topic, key, value):
        self.messages.append((topic, key, value))
        return CompletedFuture()

    def flush(self):
        self.flushed = True


class TransactionSchemaTests(unittest.TestCase):
    def test_parse_transaction_normalizes_types(self):
        event = parse_transaction(
            {
                "transaction_id": "12",
                "user_id": "104",
                "amount": "19.50",
                "timestamp": "2024-01-01 10:00:20",
            }
        )
        self.assertEqual(event["transaction_id"], 12)
        self.assertEqual(event["user_id"], 104)
        self.assertEqual(event["amount"], 19.5)
        self.assertEqual(json.loads(transaction_to_json(event)), event)

    def test_invalid_values_are_rejected(self):
        with self.assertRaises(TransactionValidationError):
            parse_transaction(
                {
                    "transaction_id": "1",
                    "user_id": "100",
                    "amount": "-1",
                    "timestamp": "2024-01-01 10:00:20",
                }
            )

    def test_csv_errors_include_line_number(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bad.csv"
            path.write_text(
                "transaction_id,user_id,amount,timestamp\n"
                "1,100,not-a-number,2024-01-01 10:00:20\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(TransactionValidationError, r"bad\.csv:2"):
                list(iter_transactions(path))


class ProducerTests(unittest.TestCase):
    def test_supplied_dataset_publishes_all_events(self):
        events = list(iter_transactions(LAB_ROOT / "data" / "transactions.csv"))
        producer = RecordingProducer()

        count = publish_transactions(producer, events, "transactions")

        self.assertEqual(count, 200)
        self.assertEqual(len(producer.messages), 200)
        self.assertTrue(producer.flushed)
        self.assertTrue(all(message[0] == "transactions" for message in producer.messages))
        self.assertEqual(producer.messages[0][1], b"103")
        self.assertEqual(json.loads(producer.messages[0][2]), events[0])
        self.assertEqual(round(sum(event["amount"] for event in events), 2), 52761.57)
        self.assertEqual(sum(event["amount"] >= 100 for event in events), 166)


if __name__ == "__main__":
    unittest.main()
