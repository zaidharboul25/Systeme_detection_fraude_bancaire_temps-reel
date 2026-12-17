"""Load the published HDFS model and score the saved 100-row test snapshot."""

from __future__ import annotations

import json

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F, types as T


MODEL_PATH = "hdfs://namenode:9000/models/v1"
METADATA_PATH = "hdfs://namenode:9000/models/v1/metadata.json"
SMOKE_ROWS_PATH = "hdfs://namenode:9000/tmp/fraud_v1_test_smoke_rows"
positive_probability = F.udf(lambda vector: float(vector[1]), T.DoubleType())


def main() -> int:
    spark = SparkSession.builder.appName("fraud-model-v1-score-smoke").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    metadata_text = "\n".join(row["value"] for row in spark.read.text(METADATA_PATH).collect())
    metadata = json.loads(metadata_text)
    threshold = float(metadata["threshold"])
    if metadata["pipeline_hdfs_path"] != "/models/v1":
        raise RuntimeError("HDFS metadata points to an unexpected model path")

    model = PipelineModel.load(MODEL_PATH)
    rows = spark.read.parquet(SMOKE_ROWS_PATH)
    if "is_fraud" in rows.columns or "label" in rows.columns:
        raise RuntimeError("Smoke input contains a label column")
    scored = (
        model.transform(rows)
        .withColumn("fraud_probability", positive_probability("probability"))
        .withColumn("prediction_at_threshold", (F.col("fraud_probability") >= threshold).cast("int"))
        .select("fraud_probability", "prediction_at_threshold")
        .collect()
    )
    if len(scored) != 100:
        raise RuntimeError(f"Expected 100 test rows, found {len(scored)}")
    print(f"Loaded /models/v1; threshold={threshold:.12f}; scored_rows={len(scored)}")
    print("row  fraud_probability  prediction_at_threshold")
    for index, row in enumerate(scored, start=1):
        print(f"{index:03d}  {row.fraud_probability:.12f}  {row.prediction_at_threshold}")
    print("Smoke check passed: 100 test rows scored and threshold predictions printed.")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
