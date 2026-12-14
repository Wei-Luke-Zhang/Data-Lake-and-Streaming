"""Train a reproducible offline model and save a Spark-readable JSON artifact."""

import argparse
import csv
import json
from pathlib import Path
from typing import List, Tuple

import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler

from model.model import FEATURE_NAMES


def read_dataset(path: Path) -> Tuple[np.ndarray, np.ndarray]:
    features: List[List[float]] = []
    labels: List[int] = []
    with path.open(newline="", encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            features.append([float(row[name]) for name in FEATURE_NAMES])
            labels.append(int(row["Class"]))
    if len(set(labels)) != 2:
        raise ValueError("training data must contain normal and fraud records")
    return np.asarray(features, dtype=float), np.asarray(labels, dtype=int)


def train(data_path: Path, model_path: Path, metrics_path: Path, seed: int) -> None:
    features, labels = read_dataset(data_path)
    x_train, x_test, y_train, y_test = train_test_split(
        features,
        labels,
        test_size=0.25,
        random_state=seed,
        stratify=labels,
    )
    scaler = StandardScaler().fit(x_train)
    classifier = LogisticRegression(
        class_weight="balanced",
        max_iter=5000,
        random_state=seed,
        solver="liblinear",
    ).fit(scaler.transform(x_train), y_train)

    probabilities = classifier.predict_proba(scaler.transform(x_test))[:, 1]
    predictions = (probabilities >= 0.5).astype(int)
    matrix = confusion_matrix(y_test, predictions)
    baseline_predictions = classifier.predict(scaler.transform(features))
    amount_index = FEATURE_NAMES.index("Amount")

    metrics = {
        "records": int(len(labels)),
        "normal_records": int((labels == 0).sum()),
        "fraud_records": int((labels == 1).sum()),
        "test_records": int(len(y_test)),
        "precision": float(precision_score(y_test, predictions, zero_division=0)),
        "recall": float(recall_score(y_test, predictions, zero_division=0)),
        "f1": float(f1_score(y_test, predictions, zero_division=0)),
        "roc_auc": float(roc_auc_score(y_test, probabilities)),
        "confusion_matrix": matrix.tolist(),
    }
    artifact = {
        "artifact_version": 1,
        "model_type": "standardized_logistic_regression",
        "feature_names": FEATURE_NAMES,
        "scaler_mean": scaler.mean_.tolist(),
        "scaler_scale": scaler.scale_.tolist(),
        "coefficients": classifier.coef_[0].tolist(),
        "intercept": float(classifier.intercept_[0]),
        "threshold": 0.5,
        "baseline": {
            "label_fraud_rate": float(labels.mean()),
            "prediction_fraud_rate": float(baseline_predictions.mean()),
            "amount_mean": float(features[:, amount_index].mean()),
            "amount_std": float(features[:, amount_index].std()),
        },
        "training": metrics,
    }

    model_path.parent.mkdir(parents=True, exist_ok=True)
    metrics_path.parent.mkdir(parents=True, exist_ok=True)
    model_path.write_text(json.dumps(artifact, indent=2) + "\n", encoding="utf-8")
    metrics_path.write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("data/creditcard_sample.csv"))
    parser.add_argument("--model", type=Path, default=Path("model/model.json"))
    parser.add_argument(
        "--metrics", type=Path, default=Path("results/training_metrics.json")
    )
    parser.add_argument("--seed", type=int, default=42)
    return parser


if __name__ == "__main__":
    arguments = build_parser().parse_args()
    train(arguments.data, arguments.model, arguments.metrics, arguments.seed)
