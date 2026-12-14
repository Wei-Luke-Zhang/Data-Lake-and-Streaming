"""Load and apply the JSON logistic-regression artifact without scikit-learn."""

import json
import math
from pathlib import Path
from typing import Any, Dict, Mapping


FEATURE_NAMES = ["V{}".format(index) for index in range(1, 29)] + ["Amount"]


def load_model(path: Path) -> Dict[str, Any]:
    artifact = json.loads(path.read_text(encoding="utf-8"))
    if artifact.get("feature_names") != FEATURE_NAMES:
        raise ValueError("model feature order does not match the streaming schema")
    return artifact


def score_record(record: Mapping[str, Any], artifact: Mapping[str, Any]) -> float:
    score = float(artifact["intercept"])
    for name, mean, scale, coefficient in zip(
        artifact["feature_names"],
        artifact["scaler_mean"],
        artifact["scaler_scale"],
        artifact["coefficients"],
    ):
        value = float(record[name])
        score += float(coefficient) * ((value - float(mean)) / float(scale))
    if score >= 0:
        return 1.0 / (1.0 + math.exp(-score))
    exponent = math.exp(score)
    return exponent / (1.0 + exponent)


def predict_record(record: Mapping[str, Any], artifact: Mapping[str, Any]) -> int:
    return int(score_record(record, artifact) >= float(artifact["threshold"]))
