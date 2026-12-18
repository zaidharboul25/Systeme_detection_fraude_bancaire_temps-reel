"""Load the published active HDFS /models/v2 pipeline and score the 100-row v2 test snapshot."""

from __future__ import annotations

import json

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F, types as T


MODEL_PATH = "hdfs://namenode:9000/models/v2"
METADATA_PATH = "hdfs://namenode:9000/models/v2/metadata.json"
SMOKE_ROWS_PATH = "hdfs://namenode:9000/tmp/fraud_v2_test_smoke_rows"
positive_probability = F.udf(lambda vector: float(vector[1]), T.DoubleType())


def main() -> int:
    spark = SparkSession.builder.appName("fraud-model-v2-score-smoke").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    metadata_text = "\n".join(row["value"] for row in spark.read.text(METADATA_PATH).collect())
    metadata = json.loads(metadata_text)
    if metadata.get("pipeline_hdfs_path") != "/models/v2" or not metadata.get("active_model"):
        raise RuntimeError("HDFS /models/v2/metadata.json must identify the active /models/v2 model")

    threshold = float(metadata["threshold"])
    high_severity_threshold = float(metadata["high_severity_threshold"])

    model = PipelineModel.load(MODEL_PATH)
    rows = spark.read.parquet(SMOKE_ROWS_PATH)
    forbidden = {"is_fraud", "label", "is_merchant_cat_mismatch"} & set(rows.columns)
    if forbidden:
        raise RuntimeError(f"Smoke input contains forbidden columns: {sorted(forbidden)}")
    if len(rows.columns) != 25:
        raise RuntimeError(f"Expected 25 v2 input columns, found {len(rows.columns)}: {rows.columns}")

    scored = (
        model.transform(rows)
        .withColumn("fraud_probability", positive_probability("probability"))
        .withColumn("alert", (F.col("fraud_probability") >= threshold).cast("int"))
        .withColumn(
            "high_severity_alert",
            (F.col("fraud_probability") >= high_severity_threshold).cast("int"),
        )
        .select("fraud_probability", "alert", "high_severity_alert")
        .collect()
    )
    if len(scored) != 100:
        raise RuntimeError(f"Expected 100 test rows, found {len(scored)}")

    n_alerts = sum(int(r.alert) for r in scored)
    n_high = sum(int(r.high_severity_alert) for r in scored)
    print(
        f"Loaded /models/v2 (active_model=true, features=25); "
        f"threshold={threshold:.12f}; high_severity_threshold={high_severity_threshold:.12f}; "
        f"scored_rows={len(scored)}; alerts={n_alerts}; high_severity_alerts={n_high}"
    )
    print("row  fraud_probability  alert  high_severity_alert")
    for index, row in enumerate(scored, start=1):
        print(
            f"{index:03d}  {row.fraud_probability:.12f}  {row.alert}      {row.high_severity_alert}"
        )
    print("Smoke check passed: 100 v2 test rows scored against /models/v2.")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
