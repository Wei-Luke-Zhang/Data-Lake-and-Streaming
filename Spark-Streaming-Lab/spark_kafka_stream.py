"""Kafka to Spark Structured Streaming transaction pipeline."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Optional, Sequence


KAFKA_CONNECTOR = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="transactions")
    parser.add_argument("--starting-offsets", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--min-amount", type=float, default=100.0)
    parser.add_argument("--sink", choices=("console", "memory", "json"), default="console")
    parser.add_argument("--output", type=Path, default=Path("output/transactions"))
    parser.add_argument("--checkpoint", type=Path, default=Path(".runtime/checkpoint"))
    parser.add_argument("--query-name", default="filtered_transactions")
    parser.add_argument(
        "--trigger",
        choices=("processing-time", "available-now"),
        default="processing-time",
    )
    parser.add_argument("--processing-time", default="5 seconds")
    return parser


def create_spark_session():
    """Create the Spark session used by the streaming application."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName("KafkaTransactionStreaming")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )


def read_kafka_stream(spark, bootstrap_servers: str, topic: str, starting_offsets: str):
    """Read Kafka records as Spark's native streaming DataFrame."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


def transform_transactions(kafka_stream, min_amount: float):
    """Parse transaction JSON and retain events at or above the threshold."""
    from pyspark.sql.functions import col, from_json
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    transaction_schema = StructType(
        [
            StructField("transaction_id", IntegerType(), nullable=False),
            StructField("user_id", IntegerType(), nullable=False),
            StructField("amount", DoubleType(), nullable=False),
            StructField("timestamp", StringType(), nullable=False),
        ]
    )

    decoded = kafka_stream.selectExpr(
        "CAST(key AS STRING) AS message_key",
        "CAST(value AS STRING) AS message_value",
        "partition AS kafka_partition",
        "offset AS kafka_offset",
        "timestamp AS kafka_timestamp",
    )

    return (
        decoded.withColumn("event", from_json(col("message_value"), transaction_schema))
        .filter(col("event").isNotNull())
        .select(
            "message_key",
            col("event.transaction_id").alias("transaction_id"),
            col("event.user_id").alias("user_id"),
            col("event.amount").alias("amount"),
            col("event.timestamp").alias("event_timestamp"),
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
        )
        .filter(col("amount") >= min_amount)
    )


def start_query(stream, args):
    """Start the selected console, memory, or JSON output sink."""
    writer = stream.writeStream.outputMode("append").queryName(args.query_name)

    if args.sink == "console":
        writer = writer.format("console").option("truncate", "false")
    elif args.sink == "memory":
        writer = writer.format("memory")
    else:
        writer = (
            writer.format("json")
            .option("path", str(args.output))
            .option("checkpointLocation", str(args.checkpoint))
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

    query = None
    try:
        kafka_stream = read_kafka_stream(
            spark,
            args.bootstrap_servers,
            args.topic,
            args.starting_offsets,
        )
        print("Kafka source schema:")
        kafka_stream.printSchema()

        filtered_stream = transform_transactions(kafka_stream, args.min_amount)
        print("Filtered transaction schema:")
        filtered_stream.printSchema()

        query = start_query(filtered_stream, args)
        query.awaitTermination()
    except KeyboardInterrupt:
        if query is not None:
            query.stop()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
