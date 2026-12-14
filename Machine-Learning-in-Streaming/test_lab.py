"""Focused offline checks for the streaming machine-learning pipeline."""

import csv
import importlib.util
import json
import math
import unittest
from pathlib import Path

from model.model import FEATURE_NAMES, load_model, score_record


ROOT = Path(__file__).parent


def load_producer_module():
    path = ROOT / "kafka" / "producer.py"
    spec = importlib.util.spec_from_file_location("course_producer", path)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


class ModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.artifact = load_model(ROOT / "model" / "model.json")
        with (ROOT / "data" / "creditcard_sample.csv").open(newline="") as stream:
            cls.rows = list(csv.DictReader(stream))

    def test_sample_and_training_profile(self):
        labels = [int(row["Class"]) for row in self.rows]
        self.assertEqual(len(labels), 2100)
        self.assertEqual(sum(labels), 100)
        self.assertEqual(self.artifact["feature_names"], FEATURE_NAMES)
        self.assertNotIn("Class", FEATURE_NAMES)
        self.assertNotIn("Time", FEATURE_NAMES)

    def test_saved_model_has_useful_holdout_metrics(self):
        metrics = self.artifact["training"]
        self.assertGreater(metrics["roc_auc"], 0.90)
        self.assertGreaterEqual(metrics["recall"], 0.75)
        self.assertGreater(metrics["f1"], 0.60)

    def test_offline_scores_are_finite_and_rank_fraud_higher(self):
        normal = [row for row in self.rows if row["Class"] == "0"][:50]
        fraud = [row for row in self.rows if row["Class"] == "1"][:50]
        normal_scores = [score_record(row, self.artifact) for row in normal]
        fraud_scores = [score_record(row, self.artifact) for row in fraud]
        self.assertTrue(all(math.isfinite(score) and 0 <= score <= 1 for score in normal_scores + fraud_scores))
        self.assertGreater(sum(fraud_scores) / len(fraud_scores), sum(normal_scores) / len(normal_scores))

    def test_producer_builds_typed_events_and_controlled_drift(self):
        producer = load_producer_module()
        row = self.rows[0]
        clean = producer.event_from_row(row, 0, False, 6.0)
        drifted = producer.event_from_row(row, 0, True, 6.0)
        self.assertEqual(clean["Amount"], float(row["Amount"]))
        self.assertAlmostEqual(drifted["Amount"], clean["Amount"] * 6.0)
        self.assertAlmostEqual(drifted["V4"], clean["V4"] + 2.5)
        self.assertTrue(drifted["event_time"].endswith("+00:00"))
        json.dumps(drifted)


if __name__ == "__main__":
    unittest.main()
