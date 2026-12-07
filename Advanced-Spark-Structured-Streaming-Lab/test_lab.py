import importlib.util
import json
import unittest
from collections import Counter
from pathlib import Path

from spark.schema import classify_payload


LAB_ROOT = Path(__file__).resolve().parent
DATA_PATH = LAB_ROOT / "data" / "events_dirty.json"
PRODUCER_SPEC = importlib.util.spec_from_file_location(
    "advanced_lab_producer", LAB_ROOT / "kafka" / "producer.py"
)
if PRODUCER_SPEC is None or PRODUCER_SPEC.loader is None:
    raise RuntimeError("could not load the Kafka producer")
PRODUCER_MODULE = importlib.util.module_from_spec(PRODUCER_SPEC)
PRODUCER_SPEC.loader.exec_module(PRODUCER_MODULE)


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


class ValidationTests(unittest.TestCase):
    def test_valid_payload_is_normalized(self):
        event, reason = classify_payload(
            json.dumps(
                {
                    "device_id": "sensor-7",
                    "event_time": "2025-12-17T12:15:07.123456",
                    "temperature": 21.5,
                    "country": "FR",
                }
            )
        )
        self.assertIsNone(reason)
        self.assertEqual(event["country"], "France")
        self.assertEqual(event["temperature"], 21.5)

    def test_rejection_reasons_are_specific(self):
        cases = {
            "THIS_IS_NOT_JSON": "malformed_json",
            '{"temperature": 20}': "missing_device_id",
            '{"device_id":"bad","event_time":"2025-12-17T12:15:07.123456","temperature":20,"country":"FR"}': "invalid_device_id",
            '{"device_id":"sensor-1","temperature":20,"country":"FR"}': "missing_event_time",
            '{"device_id":"sensor-1","event_time":"yesterday","temperature":20,"country":"FR"}': "invalid_event_time",
            '{"device_id":"sensor-1","event_time":"2025-12-17T12:15:07.123456","country":"FR"}': "missing_temperature",
            '{"device_id":"sensor-1","event_time":"2025-12-17T12:15:07.123456","temperature":"20","country":"FR"}': "invalid_temperature_type",
            '{"device_id":"sensor-1","event_time":"2025-12-17T12:15:07.123456","temperature":-999,"country":"FR"}': "temperature_out_of_range",
            '{"device_id":"sensor-1","event_time":"2025-12-17T12:15:07.123456","temperature":20,"country":""}': "missing_country",
            '{"device_id":"sensor-1","event_time":"2025-12-17T12:15:07.123456","temperature":20,"country":"Germnay"}': "invalid_country",
        }
        for payload, expected in cases.items():
            with self.subTest(expected=expected):
                event, reason = classify_payload(payload)
                self.assertIsNone(event)
                self.assertEqual(reason, expected)

    def test_original_dataset_profile_is_stable(self):
        counts = Counter()
        for payload in PRODUCER_MODULE.iter_payloads(DATA_PATH):
            _, reason = classify_payload(payload)
            counts[reason or "valid"] += 1

        self.assertEqual(
            counts,
            Counter(
                {
                    "valid": 85,
                    "malformed_json": 193,
                    "missing_device_id": 214,
                    "missing_temperature": 106,
                    "invalid_temperature_type": 208,
                    "temperature_out_of_range": 100,
                    "missing_country": 37,
                    "invalid_country": 57,
                }
            ),
        )


class ProducerTests(unittest.TestCase):
    def test_producer_preserves_all_original_lines(self):
        payloads = list(PRODUCER_MODULE.iter_payloads(DATA_PATH))
        producer = RecordingProducer()

        count = PRODUCER_MODULE.publish_payloads(
            producer, payloads, "sensor-events", interval=0
        )

        self.assertEqual(count, 1000)
        self.assertEqual(len(producer.messages), 1000)
        self.assertTrue(producer.flushed)
        self.assertEqual(producer.messages[0][1], b"1")
        self.assertEqual(producer.messages[0][2].decode("utf-8"), payloads[0])
        self.assertIn(b"THIS_IS_NOT_JSON", [message[2] for message in producer.messages])


if __name__ == "__main__":
    unittest.main()
