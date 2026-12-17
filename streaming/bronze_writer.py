#!/usr/bin/env python3
"""
Spark 3.5.3 Structured Streaming Bronze Writer (Step 2).
- Reads raw messages from Kafka `transactions` (INTERNAL listener kafka:29092).
- Zero JSON parsing, zero filtering, zero deduplication at Bronze:
  corrupted and duplicate lines survive intact in `raw_json` so Silver (Pig/MR)
  and the real-time validator can reject and count them.
- Exact columns:
    raw_json (string), kafka_key (string), kafka_partition (int),
    kafka_offset (long), kafka_ts (timestamp, t0), ingest_date (string, partition key).
- Writes Parquet partitioned by `ingest_date` to /datalake/bronze/transactions
  with checkpoint in /checkpoints/bronze and trigger(processingTime='2 seconds').
"""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bronze Kafka -> HDFS Parquet streaming job.")
    parser.add_argument(
        "--bootstrap",
        default="kafka:29092",
        help="Kafka INTERNAL bootstrap servers (default: kafka:29092).",
    )
    parser.add_argument("--topic", default="transactions", help="Source Kafka topic.")
    parser.add_argument(
        "--output-path",
        default="hdfs://namenode:9000/datalake/bronze/transactions",
        help="Target HDFS Bronze Parquet directory.",
    )
    parser.add_argument(
        "--checkpoint-path",
        default="hdfs://namenode:9000/checkpoints/bronze",
        help="HDFS Structured Streaming checkpoint directory.",
    )
    parser.add_argument(
        "--trigger-interval",
        default="2 seconds",
        help="Micro-batch processingTime trigger interval (default: '2 seconds').",
    )
    parser.add_argument(
        "--starting-offsets",
        default="earliest",
        help="Initial offsets when no checkpoint exists (default: earliest).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    spark = (
        SparkSession.builder.appName("fraud-bronze-writer")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    # Raw pass-through projection: kafka_ts is Kafka CREATE_TIME (t0 for <5s latency SLA)
    bronze_df = kafka_df.select(
        F.col("value").cast("string").alias("raw_json"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("long").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.date_format(F.col("timestamp"), "yyyy-MM-dd").alias("ingest_date"),
    )

    print(
        f"[bronze_writer] Starting stream: {args.bootstrap}/{args.topic} -> {args.output_path} "
        f"(checkpoint={args.checkpoint_path}, trigger='{args.trigger_interval}')"
    )

    query = (
        bronze_df.writeStream.format("parquet")
        .outputMode("append")
        .partitionBy("ingest_date")
        .option("path", args.output_path)
        .option("checkpointLocation", args.checkpoint_path)
        .trigger(processingTime=args.trigger_interval)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
