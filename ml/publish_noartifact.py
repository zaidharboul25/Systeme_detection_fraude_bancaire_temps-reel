"""Publish the ablated alternative under its own HDFS path without replacing v1."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import SparkSession, functions as F, types as T

from ablation import C_FN, C_FP, MIN_RECALL, choose_threshold
from evaluate import auc_pr_trapezoid, bootstrap_intervals
from train import chronological_ranges, load_joined, select_range


SOURCE_MODEL = "hdfs://namenode:9000/tmp/fraud_v1_no_mismatch_no_categorie_candidate"
DESTINATION = "hdfs://namenode:9000/models/v1_noartifact"
METADATA_LOCAL = Path("/workspace/ml/model_v1_noartifact_metadata.json")
CODE_GIT_HASH = "d5243fb9fafc51d1cfd1ba9c63d554c23a12478d"
positive_probability = F.udf(lambda vector: float(vector[1]), T.DoubleType())


def main() -> int:
    metadata = json.loads(METADATA_LOCAL.read_text(encoding="utf-8"))
    if metadata["pipeline_hdfs_path"] != "/models/v1_noartifact" or metadata["active_model"]:
        raise RuntimeError("Alternative metadata must identify a non-active /models/v1_noartifact model")
    spark = SparkSession.builder.appName("fraud-model-v1-noartifact-publish").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    conf = spark._jsc.hadoopConfiguration()
    destination = spark._jvm.org.apache.hadoop.fs.Path(DESTINATION)
    fs = destination.getFileSystem(conf)
    if fs.exists(destination):
        raise FileExistsError(f"Refusing to overwrite existing HDFS alternative path: {DESTINATION}")

    model = PipelineModel.load(SOURCE_MODEL)
    joined = load_joined(spark)
    ranges = chronological_ranges(joined)
    evaluator = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    validation_rows = model.transform(select_range(joined, ranges["validation"])).select(
        "label", positive_probability("probability").alias("fraud_probability")
    ).collect()
    val_labels = np.asarray([int(row.label) for row in validation_rows], dtype=np.int8)
    val_scores = np.asarray([float(row.fraud_probability) for row in validation_rows], dtype=np.float64)
    selected = choose_threshold(val_labels, val_scores)
    threshold, val_recall, val_precision, val_cost, val_tp, val_fp, val_fn = selected

    test_rows = model.transform(select_range(joined, ranges["test"])).select(
        "label", positive_probability("probability").alias("fraud_probability")
    ).collect()
    labels = np.asarray([int(row.label) for row in test_rows], dtype=np.int8)
    scores = np.asarray([float(row.fraud_probability) for row in test_rows], dtype=np.float64)
    predicted = scores >= threshold
    tp = int(np.count_nonzero(predicted & (labels == 1)))
    fp = int(np.count_nonzero(predicted & (labels == 0)))
    fn = int(np.count_nonzero(~predicted & (labels == 1)))
    tn = int(np.count_nonzero(~predicted & (labels == 0)))
    recall = tp / (tp + fn) if tp + fn else 0.0
    precision = tp / (tp + fp) if tp + fp else 0.0
    f1 = 2 * recall * precision / (recall + precision) if recall + precision else 0.0
    cost = C_FN * fn + C_FP * fp
    intervals = bootstrap_intervals(labels, scores, threshold)

    metadata["threshold"] = threshold
    metadata["threshold_selection"].update(
        {"validation_recall": val_recall, "validation_precision": val_precision, "validation_cost": val_cost}
    )
    metadata["validation_metrics"].update(
        {"auc_pr": evaluator.evaluate(model.transform(select_range(joined, ranges["validation"]))),
         "threshold": threshold, "recall": val_recall, "precision": val_precision,
         "business_cost": val_cost, "tp": val_tp, "fp": val_fp, "fn": val_fn}
    )
    metadata["test_metrics"] = {
        "threshold": threshold,
        "auc_pr": {"estimate": auc_pr_trapezoid(labels, scores), "bootstrap_95_ci": intervals["auc_pr"]},
        "recall": {"estimate": recall, "bootstrap_95_ci": intervals["recall"]},
        "precision": {"estimate": precision, "bootstrap_95_ci": intervals["precision"]},
        "f1": f1,
        "confusion_matrix": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
        "business_cost": cost,
        "bootstrap_resamples": 1000,
        "bootstrap_seed": 20261217,
    }
    metadata["code_git_hash"] = CODE_GIT_HASH
    METADATA_LOCAL.write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    model.write().save(DESTINATION)
    metadata_path = spark._jvm.org.apache.hadoop.fs.Path(f"{DESTINATION}/metadata.json")
    metadata_fs = metadata_path.getFileSystem(conf)
    writer = spark._jvm.java.io.OutputStreamWriter(
        metadata_fs.create(metadata_path, False), spark._jvm.java.nio.charset.StandardCharsets.UTF_8
    )
    writer.write(json.dumps(metadata, indent=2, sort_keys=True) + "\n")
    writer.close()
    print(f"Ablated PipelineModel saved to {DESTINATION}")
    print(f"Alternative metadata saved to {DESTINATION}/metadata.json")
    print(
        f"Recomputed validation threshold={threshold:.12f}, recall={val_recall:.6f}, "
        f"precision={val_precision:.6f}, cost={val_cost:.0f}"
    )
    print(
        f"Ablation test metrics: AUC-PR={metadata['test_metrics']['auc_pr']['estimate']:.6f} "
        f"CI={intervals['auc_pr']}, recall={recall:.6f}, precision={precision:.6f}, "
        f"F1={f1:.6f}, confusion=(TN={tn}, FP={fp}, FN={fn}, TP={tp}), cost={cost:.0f}"
    )
    print("Active /models/v1 path and threshold were not modified.")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
