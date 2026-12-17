#!/usr/bin/env python3
"""
Container-side Spark 3.5.3 smoke test inside `fraud-spark`:
(3b) Reads messages from Kafka INTERNAL listener (kafka:29092, topic `transactions`)
     and writes Parquet to hdfs://namenode:9000/datalake/bronze/_smoke.
(3c) Reads the Parquet back from HDFS and prints the exact row count and contents.
(3e) Connects from `fraud-spark` to HBase Thrift (`hbase:9090`), creates `_smoke_hbase`
     if needed, writes one row, and reads it back.
"""

from __future__ import annotations

import happybase
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

KAFKA_INTERNAL = "kafka:29092"
HDFS_SMOKE_PATH = "hdfs://namenode:9000/datalake/bronze/_smoke"
HBASE_HOST = "hbase"
HBASE_PORT = 9090
HBASE_SMOKE_TABLE = "_smoke_hbase"


def main() -> None:
    spark = (
        SparkSession.builder.appName("step1-infra-smoke-test")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[SPARK] Reading batch from Kafka INTERNAL ({KAFKA_INTERNAL}) topic=transactions...")
    raw_df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_INTERNAL)
        .option("subscribe", "transactions")
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    parsed_df = raw_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_ts"),
    ).filter(F.col("raw_json").contains("smoke-tx-"))

    print(f"[SPARK->HDFS] Writing Parquet to {HDFS_SMOKE_PATH} ...")
    parsed_df.write.mode("overwrite").parquet(HDFS_SMOKE_PATH)

    print(f"[HDFS->SPARK] Reading Parquet back from {HDFS_SMOKE_PATH} ...")
    read_back_df = spark.read.parquet(HDFS_SMOKE_PATH)
    cnt = read_back_df.count()
    print(f"[HDFS->SPARK] PARQUET_ROW_COUNT = {cnt}")
    read_back_df.orderBy("kafka_key").show(truncate=False)

    print(f"[SPARK->HBASE THRIFT] Connecting to {HBASE_HOST}:{HBASE_PORT} ...")
    conn = happybase.Connection(host=HBASE_HOST, port=HBASE_PORT, timeout=10000)
    conn.open()
    existing = [t.decode("utf-8") for t in conn.tables()]
    if HBASE_SMOKE_TABLE not in existing:
        conn.create_table(HBASE_SMOKE_TABLE, {"cf": dict()})

    table = conn.table(HBASE_SMOKE_TABLE)
    table.put(b"row-spark-1", {b"cf:msg": b"hello_from_fraud_spark", b"cf:count": str(cnt).encode("utf-8")})
    fetched = table.row(b"row-spark-1")
    print(f"[SPARK->HBASE THRIFT] Wrote & read row-spark-1 -> {fetched}")
    conn.close()

    spark.stop()


if __name__ == "__main__":
    main()
