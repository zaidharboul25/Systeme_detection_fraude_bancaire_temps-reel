"""Score the test rows through /models/v2 from streaming-computed features and from Hive gold features."""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ml"))

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F, types as T

from train import load_joined

MODEL_PATH = "hdfs://namenode:9000/models/v2"
STREAM_PATH = "hdfs://namenode:9000/tmp/fraud_stream_features_test"
LIMIT = 1e-9
prob1 = F.udf(lambda v: float(v[1]), T.DoubleType())


def main() -> int:
    spark = SparkSession.builder.appName("profils-score-parity").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    model = PipelineModel.load(MODEL_PATH)
    stream = spark.read.parquet(STREAM_PATH)
    features = [c for c in stream.columns if c != "id_transaction"]

    # Hive side: exactly the training-time frame (gold + raw ville, numerics cast to double), restricted to the test ids.
    hive = load_joined(spark).join(stream.select("id_transaction"), "id_transaction", "inner")
    stream_in = stream.select("id_transaction", *features)
    hive_in = hive.select("id_transaction", *features)
    assert stream_in.dtypes == hive_in.dtypes, (stream_in.dtypes, hive_in.dtypes)

    s = model.transform(stream_in).select("id_transaction", prob1("probability").alias("p_stream"))
    h = model.transform(hive_in).select("id_transaction", prob1("probability").alias("p_hive"))
    both = s.join(h, "id_transaction", "inner").withColumn("diff", F.abs(F.col("p_stream") - F.col("p_hive"))).cache()
    n_stream, n_hive, n_both = stream.count(), hive.count(), both.count()
    stats = both.agg(F.max("diff"), F.avg("diff"), F.sum((F.col("diff") > 0).cast("int")), F.min("p_stream"), F.max("p_stream")).first()
    threshold = 0.41355311565431485
    flips = both.filter((F.col("p_stream") >= threshold) != (F.col("p_hive") >= threshold)).count()
    print(f"model={MODEL_PATH} feature columns={len(features)} (identical column names and dtypes on both sides)")
    print(f"rows: stream={n_stream} hive={n_hive} joined={n_both}")
    print(f"probability range stream: [{stats[3]:.6f}, {stats[4]:.6f}]")
    print(f"max |p_stream - p_hive| = {stats[0]:.3e}; mean = {stats[1]:.3e}; rows with any difference = {stats[2]}")
    print(f"alert decisions that differ at threshold {threshold}: {flips}")
    ok = n_stream == n_hive == n_both and stats[0] < LIMIT
    print(f"SCORE PARITY (max diff < {LIMIT:g}):", "PASS" if ok else "FAIL")
    spark.stop()
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
