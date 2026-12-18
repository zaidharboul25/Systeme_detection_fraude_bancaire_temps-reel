"""Publish /models/v2 as active model, demote /models/v1, and delete /models/v1_noartifact."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import SparkSession, functions as F

from train import FEATURES, MODEL_PATHS, chronological_ranges, load_joined, select_range


SOURCE_MODEL = MODEL_PATHS["RandomForest"]
V2_DESTINATION = "hdfs://namenode:9000/models/v2"
V1_DESTINATION = "hdfs://namenode:9000/models/v1"
V1_NOARTIFACT_PATH = "hdfs://namenode:9000/models/v1_noartifact"
SMOKE_ROWS_V2_TMP = "hdfs://namenode:9000/tmp/fraud_v2_test_smoke_rows"

V1_METADATA_LOCAL = Path("/workspace/ml/model_v1_metadata.json")
V2_METADATA_LOCAL = Path("/workspace/ml/model_v2_metadata.json")


def write_hdfs_json(spark: SparkSession, hdfs_uri: str, payload: dict) -> None:
    conf = spark._jsc.hadoopConfiguration()
    target = spark._jvm.org.apache.hadoop.fs.Path(hdfs_uri)
    fs = target.getFileSystem(conf)
    writer = spark._jvm.java.io.OutputStreamWriter(
        fs.create(target, True), spark._jvm.java.nio.charset.StandardCharsets.UTF_8
    )
    writer.write(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    writer.close()


def main() -> int:
    spark = SparkSession.builder.appName("fraud-model-v2-publish").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    conf = spark._jsc.hadoopConfiguration()

    joined = load_joined(spark)
    ranges = chronological_ranges(joined)
    train_df = select_range(joined, ranges["train"])
    val_df = select_range(joined, ranges["validation"])
    test_df = select_range(joined, ranges["test"])

    # Stage 100-row v2 test feature snapshot (labels excluded) for score_smoke.py
    test_df.orderBy("id_transaction").limit(100).select(*FEATURES).write.mode("overwrite").parquet(
        SMOKE_ROWS_V2_TMP
    )

    # 1. Publish /models/v2 PipelineModel
    model = PipelineModel.load(SOURCE_MODEL)
    forest = next(
        (stage for stage in model.stages if isinstance(stage, RandomForestClassificationModel)),
        None,
    )
    if forest is None:
        raise RuntimeError("Expected RandomForestClassificationModel in selected v2 pipeline")

    evaluator = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )
    val_auc_pr = float(evaluator.evaluate(model.transform(val_df)))

    model.write().overwrite().save(V2_DESTINATION)

    v2_metadata = {
        "active_model": True,
        "role": "active_production_model",
        "model_version": "v2",
        "model_family": "RandomForest",
        "model_parameters": {
            "numTrees": int(forest.getNumTrees),
            "maxDepth": int(forest.getOrDefault(forest.getParam("maxDepth"))),
            "maxBins": int(forest.getOrDefault(forest.getParam("maxBins"))),
            "seed": 20261217,
        },
        "pipeline_hdfs_path": "/models/v2",
        "removed_artifact_features": ["is_merchant_cat_mismatch"],
        "retained_categorical_note": "categorie kept; removing it in v1_noartifact dropped test AUC-PR from 0.616641 to 0.446435",
        "features": FEATURES,
        "feature_count": len(FEATURES),
        "preprocessing": {
            "numeric_imputer": "Imputer(strategy=median), fitted on train only",
            "categorical_indexer": "StringIndexer(handleInvalid=keep)",
            "one_hot_encoder": "OneHotEncoder(handleInvalid=keep, dropLast=false)",
            "assembler": "VectorAssembler(handleInvalid=keep)",
            "scaler": "StandardScaler(withMean=false, withStd=true)",
        },
        "temporal_split": {
            "train": {
                "start": str(ranges["train"][0]),
                "end": str(ranges["train"][1]),
                "days": 127,
                "rows": int(train_df.count()),
                "frauds": int(train_df.agg(F.sum("label")).first()[0]),
            },
            "validation": {
                "start": str(ranges["validation"][0]),
                "end": str(ranges["validation"][1]),
                "days": 27,
                "rows": int(val_df.count()),
                "frauds": int(val_df.agg(F.sum("label")).first()[0]),
            },
            "test": {
                "start": str(ranges["test"][0]),
                "end": str(ranges["test"][1]),
                "days": 27,
                "rows": int(test_df.count()),
                "frauds": int(test_df.agg(F.sum("label")).first()[0]),
            },
        },
        "validation_auc_pr": val_auc_pr,
        "runtime": {"spark": "3.5.3", "master": "local[2]"},
    }
    V2_METADATA_LOCAL.write_text(
        json.dumps(v2_metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    write_hdfs_json(spark, f"{V2_DESTINATION}/metadata.json", v2_metadata)
    print(f"Published active v2 PipelineModel -> {V2_DESTINATION} (validation AUC-PR={val_auc_pr:.6f})")
    print(f"Saved v2 metadata -> {V2_DESTINATION}/metadata.json and {V2_METADATA_LOCAL}")

    # 2. Demote /models/v1 to active_model=false, role="reference_with_generator_artifact"
    v1_metadata = json.loads(V1_METADATA_LOCAL.read_text(encoding="utf-8"))
    v1_metadata["active_model"] = False
    v1_metadata["role"] = "reference_with_generator_artifact"
    V1_METADATA_LOCAL.write_text(
        json.dumps(v1_metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    write_hdfs_json(spark, f"{V1_DESTINATION}/metadata.json", v1_metadata)
    print(
        'Updated /models/v1/metadata.json: active_model=false, role="reference_with_generator_artifact"'
    )

    # 3. Delete /models/v1_noartifact from HDFS if present
    noart_path = spark._jvm.org.apache.hadoop.fs.Path(V1_NOARTIFACT_PATH)
    noart_fs = noart_path.getFileSystem(conf)
    if noart_fs.exists(noart_path):
        noart_fs.delete(noart_path, True)
        print(f"Deleted obsolete HDFS path: {V1_NOARTIFACT_PATH}")
    else:
        print(f"HDFS path already absent: {V1_NOARTIFACT_PATH}")

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
