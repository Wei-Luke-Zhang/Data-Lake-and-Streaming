"""Phase 2: flag event-level anomalies using model risk and amount z-scores."""

import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from spark.common import (
    add_anomaly_columns,
    add_predictions,
    load_artifact,
    read_events,
    start_query,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-server", default="kafka:29092")
    parser.add_argument("--topic", default="creditcard-events")
    parser.add_argument("--model", default="/opt/lab/model/model.json")
    parser.add_argument("--z-threshold", type=float, default=5.0)
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--sink", choices=("console", "json"), default="console")
    parser.add_argument("--output", default="/opt/lab/output/anomalies")
    parser.add_argument("--checkpoint", default="/opt/lab/checkpoints/anomalies")
    parser.add_argument("--trigger", default="5 seconds")
    parser.add_argument("--available-now", action="store_true")
    return parser


def main(args: argparse.Namespace) -> None:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("StreamingAnomalyDetection").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    artifact = load_artifact(args.model)
    scored = add_predictions(read_events(spark, args), artifact)
    anomalies = add_anomaly_columns(scored, artifact, args.z_threshold).filter(
        "is_anomaly = 1"
    ).select(
        "event_id",
        "event_time",
        "Amount",
        "amount_z_score",
        "fraud_probability",
        "predicted_fraud",
        "label",
        "drifted",
        "source_offset",
    )
    query = start_query(anomalies, args, "streaming-anomaly-detection")
    query.awaitTermination()


if __name__ == "__main__":
    main(build_parser().parse_args())
