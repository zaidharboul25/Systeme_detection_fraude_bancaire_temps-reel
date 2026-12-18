"""Retrain the same temporal-validation grid for two merchant-mismatch ablations."""

from __future__ import annotations

import itertools
import json

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import SparkSession, functions as F, types as T

from evaluate import auc_pr_trapezoid, bootstrap_intervals
from train import (
    CATEGORICAL_FEATURES,
    NUMERIC_FEATURES,
    chronological_ranges,
    load_joined,
    make_pipeline,
    select_range,
)


THRESHOLD_TMP = "hdfs://namenode:9000/tmp/fraud_v1_threshold_metadata"
MODEL_FINAL_METADATA = "hdfs://namenode:9000/models/v1/metadata.json"
ARTIFACT_FEATURES = {"no_mismatch": {"is_merchant_cat_mismatch"}, "no_mismatch_no_categorie": {"is_merchant_cat_mismatch", "categorie"}}
MODEL_TMP_PATHS = {
    "no_mismatch": "hdfs://namenode:9000/tmp/fraud_v1_no_mismatch_candidate",
    "no_mismatch_no_categorie": "hdfs://namenode:9000/tmp/fraud_v1_no_mismatch_no_categorie_candidate",
}
C_FN = 500.0
C_FP = 10.0
MIN_RECALL = 0.80
positive_probability = F.udf(lambda vector: float(vector[1]), T.DoubleType())


def weight_by_class(frame):
    counts = {int(row["label"]): int(row["count"]) for row in frame.groupBy("label").count().collect()}
    total = sum(counts.values())
    weights = {label: total / (2.0 * count) for label, count in counts.items()}
    return frame.withColumn("classWeight", F.when(F.col("label") == 1.0, weights[1]).otherwise(weights[0]))


def choose_threshold(labels, scores):
    positives = int(labels.sum())
    candidates = []
    for threshold in np.unique(np.concatenate(([0.0], scores))):
        predicted = scores >= threshold
        tp = int(np.count_nonzero(predicted & (labels == 1)))
        fn = positives - tp
        fp = int(np.count_nonzero(predicted & (labels == 0)))
        recall = tp / positives if positives else 0.0
        precision = tp / (tp + fp) if tp + fp else 0.0
        cost = C_FN * fn + C_FP * fp
        candidates.append((float(threshold), recall, precision, cost, tp, fp, fn))
    feasible = [item for item in candidates if item[1] >= MIN_RECALL]
    if feasible:
        return min(feasible, key=lambda item: (item[3], -item[0]))
    return max(candidates, key=lambda item: (item[1], -item[3], item[0]))


def main() -> int:
    spark = SparkSession.builder.appName("fraud-model-v1-artifact-ablation").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    joined = load_joined(spark)
    ranges = chronological_ranges(joined)
    base_train = select_range(joined, ranges["train"]).cache()
    base_validation = select_range(joined, ranges["validation"]).cache()
    base_test = select_range(joined, ranges["test"]).cache()
    evaluator = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    grid = []
    for reg_param, elastic_net in itertools.product((0.01, 0.1), (0.0, 0.5)):
        grid.append(("LogisticRegression", {"regParam": reg_param, "elasticNetParam": elastic_net, "maxIter": 100}, LogisticRegression(
            labelCol="label", featuresCol="features", weightCol="classWeight", regParam=reg_param,
            elasticNetParam=elastic_net, maxIter=100,
        )))
    for trees, depth in itertools.product((30, 60), (5, 8)):
        grid.append(("RandomForest", {"numTrees": trees, "maxDepth": depth}, RandomForestClassifier(
            labelCol="label", featuresCol="features", weightCol="classWeight", numTrees=trees,
            maxDepth=depth, maxBins=64, seed=20261217,
        )))

    finalists = {}
    validation_results = {}
    for variant, excluded in ARTIFACT_FEATURES.items():
        numeric = [feature for feature in NUMERIC_FEATURES if feature not in excluded]
        categorical = [feature for feature in CATEGORICAL_FEATURES if feature not in excluded]
        features = numeric + categorical
        train = weight_by_class(base_train)
        family_best = {}
        print(f"\nAblation {variant}: removed={sorted(excluded)}, remaining_features={len(features)}")
        for family, params, classifier in grid:
            pipeline = make_pipeline(classifier, numeric, categorical).fit(train)
            auc_pr = evaluator.evaluate(pipeline.transform(base_validation))
            print(f"  {family} {params}: validation AUC-PR={auc_pr:.6f}")
            if family not in family_best or auc_pr > family_best[family]["auc_pr"]:
                family_best[family] = {"model": pipeline, "auc_pr": auc_pr, "params": params}
        selected_family = max(family_best, key=lambda family: family_best[family]["auc_pr"])
        best = family_best[selected_family]
        model_path = MODEL_TMP_PATHS[variant]
        best["model"].write().overwrite().save(model_path)
        scored_validation = best["model"].transform(base_validation).select(
            "label", positive_probability("probability").alias("fraud_probability")
        ).collect()
        val_labels = np.asarray([int(row.label) for row in scored_validation], dtype=np.int8)
        val_scores = np.asarray([float(row.fraud_probability) for row in scored_validation], dtype=np.float64)
        threshold_result = choose_threshold(val_labels, val_scores)
        validation_results[variant] = {
            "selected_model": selected_family,
            "validation_auc_pr": best["auc_pr"],
            "threshold": threshold_result[0],
            "validation_recall": threshold_result[1],
            "validation_precision": threshold_result[2],
            "validation_cost": threshold_result[3],
            "features": features,
        }
        finalists[variant] = {"model": best["model"], "threshold": threshold_result[0], "path": model_path}
        print(
            f"  Selected {selected_family} {best['params']}; threshold={threshold_result[0]:.6f}, "
            f"validation recall={threshold_result[1]:.6f}, precision={threshold_result[2]:.6f}, "
            f"cost={threshold_result[3]:.0f}; staged at {model_path}"
        )

    test = base_test.cache()
    test_n = test.count()
    print(f"Ablation test evaluation opened: rows={test_n:,}, frauds={int(test.agg(F.sum('label')).first()[0])}")
    test_results = {}
    for variant, finalist in finalists.items():
        rows = finalist["model"].transform(test).select(
            "label", positive_probability("probability").alias("fraud_probability")
        ).collect()
        labels = np.asarray([int(row.label) for row in rows], dtype=np.int8)
        scores = np.asarray([float(row.fraud_probability) for row in rows], dtype=np.float64)
        threshold = finalist["threshold"]
        predicted = scores >= threshold
        tp = int(np.count_nonzero(predicted & (labels == 1)))
        fp = int(np.count_nonzero(predicted & (labels == 0)))
        fn = int(np.count_nonzero(~predicted & (labels == 1)))
        recall = tp / (tp + fn) if tp + fn else 0.0
        precision = tp / (tp + fp) if tp + fp else 0.0
        f1 = 2 * recall * precision / (recall + precision) if recall + precision else 0.0
        auc_pr = auc_pr_trapezoid(labels, scores)
        intervals = bootstrap_intervals(labels, scores, threshold)
        cost = C_FN * fn + C_FP * fp
        test_results[variant] = {
            "test_auc_pr": auc_pr,
            "bootstrap_95ci": intervals,
            "recall": recall,
            "precision": precision,
            "f1": f1,
            "threshold": threshold,
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "cost": cost,
            "test_rows": len(rows),
        }
        print(
            f"TEST {variant} ({validation_results[variant]['selected_model']}): "
            f"AUC-PR={auc_pr:.6f} CI={intervals['auc_pr']}, recall={recall:.6f} "
            f"CI={intervals['recall']}, precision={precision:.6f} CI={intervals['precision']}, "
            f"F1={f1:.6f}, threshold={threshold:.6f}, FP={fp}, cost={cost:.0f}"
        )

    full_meta_rows = spark.read.text(MODEL_FINAL_METADATA).collect()
    full_meta = json.loads("\n".join(row.value for row in full_meta_rows))
    full_val_rows = spark.read.text(THRESHOLD_TMP).collect()
    full_thresholds = json.loads("\n".join(row.value for row in full_val_rows))
    full_validation_auc = full_thresholds["models"]["RandomForest"]["validation_auc_pr"]
    full_test = full_meta["test_metrics"]
    full_validation_threshold = full_thresholds["models"]["RandomForest"]
    table_rows = [
        {
            "variant": "full (RandomForest)",
            "selected_model": "RandomForest",
            "validation_auc_pr": full_validation_auc,
            "threshold": full_test["threshold"],
            "validation_recall": full_validation_threshold["validation_recall"],
            "validation_precision": full_validation_threshold["validation_precision"],
            "test_auc_pr": full_test["auc_pr"]["estimate"],
            "bootstrap_95ci": {
                "auc_pr": full_test["auc_pr"]["bootstrap_95_ci"],
                "recall": full_test["recall"]["bootstrap_95_ci"],
                "precision": full_test["precision"]["bootstrap_95_ci"],
            },
            "recall": full_test["recall"]["estimate"],
            "precision": full_test["precision"]["estimate"],
            "f1": full_test["f1"],
            "fp": full_test["confusion_matrix"]["fp"],
            "cost": full_test["business_cost"],
        }
    ]
    for variant in ARTIFACT_FEATURES:
        table_rows.append({"variant": variant, **validation_results[variant], **test_results[variant]})
    print("\nAblation comparison:")
    for item in table_rows:
        ci = item["bootstrap_95ci"]
        print(
            f"{item['variant']}: selected={item['selected_model']}, validation AUC-PR={item['validation_auc_pr']:.6f}, "
            f"test AUC-PR={item['test_auc_pr']:.6f} [{ci['auc_pr'][0]:.6f}, {ci['auc_pr'][1]:.6f}], "
            f"recall={item['recall']:.6f}, precision={item['precision']:.6f}"
        )

    report = [
        "",
        "## Merchant Mismatch Ablation (Step 4b)",
        "",
        "All variants use the same chronological split, preprocessing pipeline, manual grid, validation AUC-PR selection, and validation cost threshold (`C_fn=500`, `C_fp=10`, recall ≥ 0.80). Test metrics use the same 1,000-resample bootstrap seed `20261217`.",
        "",
        "| Variant | Selected model | Validation AUC-PR | Threshold | Validation recall | Validation precision | Test AUC-PR (95% CI) | Test recall | Test precision | Test F1 | Test FP | Test cost |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for item in table_rows:
        ci = item["bootstrap_95ci"]
        report.append(
            f"| {item['variant']} | {item['selected_model']} | {item['validation_auc_pr']:.6f} | {item['threshold']:.6f} "
            f"| {item['validation_recall']:.6f} | {item['validation_precision']:.6f} "
            f"| {item['test_auc_pr']:.6f} [{ci['auc_pr'][0]:.6f}, {ci['auc_pr'][1]:.6f}] "
            f"| {item['recall']:.6f} | {item['precision']:.6f} | {item['f1']:.6f} | {item['fp']} | {item['cost']:.0f} |"
        )
    report.append("")
    with open("/workspace/docs/model_metrics.md", "a", encoding="utf-8") as stream:
        stream.write("\n".join(report) + "\n")
    print("Appended ablation comparison to /workspace/docs/model_metrics.md")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
