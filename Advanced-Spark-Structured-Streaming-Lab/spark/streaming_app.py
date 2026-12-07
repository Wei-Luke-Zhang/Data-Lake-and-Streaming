"""Validate dirty Kafka events and compare event-time window aggregations."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Dict, Optional, Sequence

try:
    from .schema import (
        COUNTRY_ALIASES,
        DEVICE_PATTERN,
        MAX_TEMPERATURE,
        MIN_TEMPERATURE,
        event_schema,
    )
except ImportError:
    from schema import (  # type: ignore
        COUNTRY_ALIASES,
        DEVICE_PATTERN,
        MAX_TEMPERATURE,
        MIN_TEMPERATURE,
        event_schema,
    )


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:19093")
    parser.add_argument("--topic", default="sensor-events")
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--watermark", default="10 minutes")
    parser.add_argument(
        "--query",
        choices=("all", "invalid", "tumbling", "sliding", "session"),
        default="all",
    )
    parser.add_argument("--sink", choices=("console", "json"), default="json")
    parser.add_argument("--output-root", type=Path, default=Path(".runtime/output"))
    parser.add_argument("--checkpoint-root", type=Path, default=Path(".runtime/checkpoints"))
    parser.add_argument(
        "--trigger",
        choices=("processing-time", "available-now"),
        default="available-now",
    )
    parser.add_argument("--processing-time", default="5 seconds")
    return parser


def create_spark_session():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("AdvancedSparkStructuredStreaming")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )


def read_kafka_stream(spark, bootstrap_servers: str, topic: str, starting_offsets: str):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


def split_valid_and_invalid(kafka_stream):
    """Return valid events and rejected payloads with one rejection reason."""
    from pyspark.sql.functions import (
        col,
        create_map,
        from_json,
        get_json_object,
        lit,
        to_timestamp,
        trim,
        when,
    )

    country_entries = []
    for source, canonical in COUNTRY_ALIASES.items():
        country_entries.extend((lit(source), lit(canonical)))
    country_map = create_map(*country_entries)

    decoded = kafka_stream.selectExpr(
        "CAST(key AS STRING) AS message_key",
        "CAST(value AS STRING) AS raw_payload",
        "partition AS kafka_partition",
        "offset AS kafka_offset",
        "timestamp AS kafka_timestamp",
    )
    parsed = (
        decoded.withColumn(
            "event",
            from_json(
                col("raw_payload"),
                event_schema(),
                {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"},
            ),
        )
        .withColumn(
            "event_timestamp",
            to_timestamp(col("event.event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"),
        )
        .withColumn("temperature_value", col("event.temperature").cast("double"))
        .withColumn("normalized_country", country_map[col("event.country")])
    )

    raw_temperature = get_json_object(col("raw_payload"), "$.temperature")
    quoted_temperature = col("raw_payload").rlike(r'"temperature"\s*:\s*"')
    rejection_reason = (
        when(col("event._corrupt_record").isNotNull(), lit("malformed_json"))
        .when(col("event.device_id").isNull() | (trim(col("event.device_id")) == ""), lit("missing_device_id"))
        .when(~col("event.device_id").rlike(DEVICE_PATTERN), lit("invalid_device_id"))
        .when(col("event.event_time").isNull() | (trim(col("event.event_time")) == ""), lit("missing_event_time"))
        .when(col("event_timestamp").isNull(), lit("invalid_event_time"))
        .when(raw_temperature.isNull(), lit("missing_temperature"))
        .when(quoted_temperature | col("temperature_value").isNull(), lit("invalid_temperature_type"))
        .when(
            (col("temperature_value") < lit(MIN_TEMPERATURE))
            | (col("temperature_value") > lit(MAX_TEMPERATURE)),
            lit("temperature_out_of_range"),
        )
        .when(col("event.country").isNull() | (trim(col("event.country")) == ""), lit("missing_country"))
        .when(col("normalized_country").isNull(), lit("invalid_country"))
    )

    classified = parsed.withColumn("rejection_reason", rejection_reason)
    valid = classified.filter(col("rejection_reason").isNull()).select(
        col("event.device_id").alias("device_id"),
        "event_timestamp",
        col("temperature_value").alias("temperature"),
        col("normalized_country").alias("country"),
        "raw_payload",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
    )
    invalid = classified.filter(col("rejection_reason").isNotNull()).select(
        "raw_payload",
        "rejection_reason",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
    )
    return valid, invalid


def build_window_aggregations(valid_events, watermark: str) -> Dict[str, object]:
    from pyspark.sql.functions import col, count, session_window, window

    timed = valid_events.withWatermark("event_timestamp", watermark)

    tumbling = (
        timed.groupBy(
            window(col("event_timestamp"), "5 minutes").alias("event_window"),
            col("device_id"),
        )
        .agg(count("*").alias("event_count"))
        .select(
            col("event_window.start").alias("window_start"),
            col("event_window.end").alias("window_end"),
            "device_id",
            "event_count",
        )
    )

    sliding = (
        timed.groupBy(
            window(col("event_timestamp"), "5 minutes", "1 minute").alias("event_window"),
            col("device_id"),
        )
        .agg(count("*").alias("event_count"))
        .select(
            col("event_window.start").alias("window_start"),
            col("event_window.end").alias("window_end"),
            "device_id",
            "event_count",
        )
    )

    session = (
        timed.groupBy(
            session_window(col("event_timestamp"), "2 minutes").alias("event_session"),
            col("device_id"),
        )
        .agg(count("*").alias("event_count"))
        .select(
            col("event_session.start").alias("window_start"),
            col("event_session.end").alias("window_end"),
            "device_id",
            "event_count",
        )
    )
    return {"tumbling": tumbling, "sliding": sliding, "session": session}


def start_query(name: str, frame, args):
    writer = frame.writeStream.outputMode("append").queryName(name)
    if args.sink == "console":
        writer = writer.format("console").option("truncate", "false")
    else:
        writer = (
            writer.format("json")
            .option("path", str(args.output_root / name))
            .option("checkpointLocation", str(args.checkpoint_root / name))
        )

    if args.trigger == "available-now":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=args.processing_time)
    return writer.start()


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = build_argument_parser().parse_args(argv)
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    queries = []

    try:
        source = read_kafka_stream(
            spark,
            args.bootstrap_servers,
            args.topic,
            args.starting_offsets,
        )
        valid, invalid = split_valid_and_invalid(source)
        windows = build_window_aggregations(valid, args.watermark)

        print("Valid event schema:")
        valid.printSchema()
        print("Invalid event schema:")
        invalid.printSchema()

        frames = {"invalid": invalid, **windows}
        selected = frames if args.query == "all" else {args.query: frames[args.query]}
        queries = [start_query(name, frame, args) for name, frame in selected.items()]
        for query in queries:
            query.awaitTermination()
    except KeyboardInterrupt:
        for query in queries:
            if query.isActive:
                query.stop()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
