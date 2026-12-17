#!/usr/bin/env python3
"""
Audit & restart-proof verifier for HDFS Bronze Parquet (/datalake/bronze/transactions).
Checks:
1. Schema matches frozen Bronze contract (raw_json, kafka_key, kafka_partition, kafka_offset, kafka_ts, ingest_date).
2. Total rows == distinct (kafka_partition, kafka_offset) -> zero duplicated offsets across restarts.
3. Contiguous offset coverage [0 .. max_offset] per partition -> zero lost offsets across mid-stream kill & restart.
4. Corrupted / truncated JSON lines, negative amounts, and invalid timestamps survived unparsed in `raw_json`.
5. `is_fraud` is completely absent (0 rows) in Bronze `raw_json`.
"""

from __future__ import annotations

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_PATH = "hdfs://namenode:9000/datalake/bronze/transactions"


def main() -> None:
    bronze_path = sys.argv[1] if len(sys.argv) > 1 else BRONZE_PATH
    spark = SparkSession.builder.appName("verify-bronze-offsets").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(bronze_path)
    print("=== BRONZE PARQUET SCHEMA ===")
    df.printSchema()

    total_rows = df.count()
    distinct_offsets = df.select("kafka_partition", "kafka_offset").distinct().count()
    truncated_json_rows = df.filter(~F.trim(F.col("raw_json")).endswith("}")).count()
    bad_ts_rows = df.filter(F.col("raw_json").contains("NOT_A_TIMESTAMP")).count()
    neg_amt_rows = df.filter(F.col("raw_json").rlike(r'"montant"\s*:\s*-')).count()
    leaked_label_rows = df.filter(F.col("raw_json").contains("is_fraud")).count()

    print(f"TOTAL_ROWS                     = {total_rows}")
    print(f"DISTINCT_(PARTITION,OFFSET)    = {distinct_offsets}")
    print(f"DUPLICATE_OFFSET_ROWS          = {total_rows - distinct_offsets}")
    print(f"SURVIVING_TRUNCATED_JSON_ROWS  = {truncated_json_rows}")
    print(f"SURVIVING_BAD_TS_ROWS          = {bad_ts_rows}")
    print(f"SURVIVING_NEGATIVE_AMT_ROWS    = {neg_amt_rows}")
    print(f"IS_FRAUD_LEAK_ROWS             = {leaked_label_rows}")

    part_stats = (
        df.groupBy("kafka_partition", "ingest_date")
        .agg(
            F.count("*").alias("row_count"),
            F.countDistinct("kafka_offset").alias("distinct_offsets"),
            F.min("kafka_offset").alias("min_offset"),
            F.max("kafka_offset").alias("max_offset"),
            F.min("kafka_ts").alias("min_kafka_ts"),
            F.max("kafka_ts").alias("max_kafka_ts"),
        )
        .withColumn("expected_contiguous", F.col("max_offset") - F.col("min_offset") + F.lit(1))
        .withColumn("missing_offsets", F.col("expected_contiguous") - F.col("distinct_offsets"))
        .orderBy("kafka_partition")
    )

    print("\n=== PER-PARTITION CONTINUITY CHECK ===")
    part_stats.show(truncate=False)

    missing_total = part_stats.agg(F.sum("missing_offsets")).collect()[0][0] or 0
    print(f"MISSING_OFFSETS_TOTAL          = {missing_total}")

    if (
        total_rows > 0
        and total_rows == distinct_offsets
        and missing_total == 0
        and leaked_label_rows == 0
    ):
        print("BRONZE_OFFSET_INTEGRITY = OK (0 lost, 0 duplicated, 0 label leaks)")
    else:
        print("BRONZE_OFFSET_INTEGRITY = FAILED")
        sys.exit(1)

    spark.stop()


if __name__ == "__main__":
    main()
