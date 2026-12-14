"""Shared Spark schema, model expression, and streaming-query helpers."""

import json
from pathlib import Path
from typing import Any, Dict


FEATURE_NAMES = ["V{}".format(index) for index in range(1, 29)] + ["Amount"]


def load_artifact(path: str) -> Dict[str, Any]:
    artifact = json.loads(Path(path).read_text(encoding="utf-8"))
    if artifact.get("feature_names") != FEATURE_NAMES:
        raise ValueError("model feature order does not match the streaming schema")
    return artifact


def event_schema():
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    fields = [
        StructField("event_id", StringType(), False),
        StructField("event_time", StringType(), False),
        StructField("label", IntegerType(), False),
        StructField("drifted", BooleanType(), False),
    ]
    fields.extend(StructField(name, DoubleType(), False) for name in FEATURE_NAMES)
    return StructType(fields)


def read_events(spark, args):
    from pyspark.sql import functions as F

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_server)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = raw.select(
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("value").cast("string").alias("raw_payload"),
    ).withColumn("event", F.from_json("raw_payload", event_schema()))
    return (
        parsed.filter(F.col("event").isNotNull())
        .select("event.*", "source_topic", "source_partition", "source_offset")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )


def add_predictions(frame, artifact):
    from pyspark.sql import functions as F

    logit = F.lit(float(artifact["intercept"]))
    for name, mean, scale, coefficient in zip(
        artifact["feature_names"],
        artifact["scaler_mean"],
        artifact["scaler_scale"],
        artifact["coefficients"],
    ):
        standardized = (F.col(name) - F.lit(float(mean))) / F.lit(float(scale))
        logit = logit + F.lit(float(coefficient)) * standardized
    probability = F.lit(1.0) / (F.lit(1.0) + F.exp(-logit))
    return (
        frame.withColumn("fraud_probability", probability)
        .withColumn(
            "predicted_fraud",
            (F.col("fraud_probability") >= F.lit(float(artifact["threshold"]))).cast(
                "integer"
            ),
        )
    )


def add_anomaly_columns(frame, artifact, z_threshold: float):
    from pyspark.sql import functions as F

    baseline = artifact["baseline"]
    amount_z_score = F.abs(
        (F.col("Amount") - F.lit(float(baseline["amount_mean"])))
        / F.lit(float(baseline["amount_std"]))
    )
    return frame.withColumn("amount_z_score", amount_z_score).withColumn(
        "is_anomaly",
        (
            (F.col("predicted_fraud") == 1)
            | (F.col("amount_z_score") >= F.lit(float(z_threshold)))
        ).cast("integer"),
    )


def start_query(frame, args, query_name: str, output_mode: str = "append"):
    writer = (
        frame.writeStream.queryName(query_name)
        .outputMode(output_mode)
        .option("checkpointLocation", args.checkpoint)
    )
    if args.sink == "console":
        writer = writer.format("console").option("truncate", "false")
    else:
        writer = writer.format("json").option("path", args.output)
    if args.available_now:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime=args.trigger).start()
