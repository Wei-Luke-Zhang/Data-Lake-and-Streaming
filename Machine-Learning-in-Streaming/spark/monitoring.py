"""Phase 3: monitor windowed prediction behavior and flag potential drift."""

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
    parser.add_argument("--window", default="30 minutes")
    parser.add_argument("--watermark", default="10 minutes")
    parser.add_argument("--z-threshold", type=float, default=5.0)
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--sink", choices=("console", "json"), default="console")
    parser.add_argument("--output", default="/opt/lab/output/monitoring")
    parser.add_argument("--checkpoint", default="/opt/lab/checkpoints/monitoring")
    parser.add_argument("--trigger", default="5 seconds")
    parser.add_argument("--available-now", action="store_true")
    return parser


def main(args: argparse.Namespace) -> None:
    from pyspark.sql import SparkSession, functions as F

    spark = SparkSession.builder.appName("StreamingModelMonitoring").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    artifact = load_artifact(args.model)
    predictions = add_predictions(read_events(spark, args), artifact)
    monitored = add_anomaly_columns(predictions, artifact, args.z_threshold)
    baseline = artifact["baseline"]

    metrics = (
        monitored.withWatermark("event_time", args.watermark)
        .groupBy(F.window("event_time", args.window))
        .agg(
            F.count("*").alias("event_count"),
            F.avg("fraud_probability").alias("mean_fraud_probability"),
            F.avg("predicted_fraud").alias("predicted_fraud_rate"),
            F.avg("label").alias("observed_label_rate"),
            F.avg("Amount").alias("mean_amount"),
            F.avg("is_anomaly").alias("anomaly_rate"),
            F.avg(F.col("drifted").cast("double")).alias("injected_drift_fraction"),
        )
        .withColumn(
            "amount_drift",
            (
                F.abs(F.col("mean_amount") - F.lit(float(baseline["amount_mean"])))
                > F.lit(float(baseline["amount_std"]))
            ),
        )
        .withColumn(
            "prediction_drift",
            (
                F.abs(
                    F.col("predicted_fraud_rate")
                    - F.lit(float(baseline["prediction_fraud_rate"]))
                )
                > F.lit(0.10)
            ),
        )
        .withColumn("potential_drift", F.col("amount_drift") | F.col("prediction_drift"))
    )
    query = start_query(metrics, args, "streaming-model-monitoring")
    query.awaitTermination()


if __name__ == "__main__":
    main(build_parser().parse_args())
