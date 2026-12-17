"""Select a fraud threshold by validation business cost subject to recall."""

from __future__ import annotations

import argparse
import json

import numpy as np
from pyspark.mllib.evaluation import BinaryClassificationMetrics
from pyspark.sql import SparkSession


VALIDATION_PATHS = {
    "LogisticRegression": "hdfs://namenode:9000/tmp/fraud_v1_logistic_validation_scores",
    "RandomForest": "hdfs://namenode:9000/tmp/fraud_v1_random_forest_validation_scores",
}
THRESHOLD_TMP = "hdfs://namenode:9000/tmp/fraud_v1_threshold_metadata"


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--c-fn", type=float, default=500.0, help="Cost per false negative")
    parser.add_argument("--c-fp", type=float, default=10.0, help="Cost per false positive")
    parser.add_argument("--min-recall", type=float, default=0.80)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = SparkSession.builder.appName("fraud-model-v1-threshold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    family_results = {}
    for family, path in VALIDATION_PATHS.items():
        rows = spark.read.parquet(path).select("label", "fraud_probability").collect()
        if not rows:
            raise RuntimeError(f"Validation score set is empty for {family}")
        labels = np.asarray([int(row.label) for row in rows], dtype=np.int8)
        scores = np.asarray([float(row.fraud_probability) for row in rows], dtype=np.float64)
        auc_pr = float(
            BinaryClassificationMetrics(
                spark.sparkContext.parallelize(list(zip(scores.tolist(), labels.astype(float).tolist())))
            ).areaUnderPR
        )
        positives = int(labels.sum())
        if positives == 0:
            raise RuntimeError(f"Validation split has no fraud positives for {family}")

        thresholds = np.unique(np.concatenate(([0.0], scores)))
        candidates = []
        for threshold in thresholds:
            predicted = scores >= threshold
            tp = int(np.count_nonzero(predicted & (labels == 1)))
            fn = positives - tp
            fp = int(np.count_nonzero(predicted & (labels == 0)))
            recall = tp / positives
            precision = tp / (tp + fp) if tp + fp else 0.0
            cost = args.c_fn * fn + args.c_fp * fp
            candidates.append((float(threshold), recall, precision, cost, tp, fp, fn))

        feasible = [item for item in candidates if item[1] >= args.min_recall]
        if feasible:
            chosen = min(feasible, key=lambda item: (item[3], -item[0]))
            status = "feasible"
        else:
            chosen = max(candidates, key=lambda item: (item[1], -item[3], item[0]))
            status = "recall_constraint_unreachable"

        family_results[family] = {
            "status": status,
            "validation_auc_pr": auc_pr,
            "threshold": chosen[0],
            "validation_recall": chosen[1],
            "validation_precision": chosen[2],
            "validation_cost": chosen[3],
            "tp": chosen[4],
            "fp": chosen[5],
            "fn": chosen[6],
            "validation_rows": len(rows),
            "validation_frauds": positives,
        }
    result = {
        "models": family_results,
        "selected_model": max(family_results, key=lambda family: family_results[family]["validation_auc_pr"]),
        "C_fn": args.c_fn,
        "C_fp": args.c_fp,
        "min_recall": args.min_recall,
    }
    print(json.dumps(result, indent=2, sort_keys=True))
    spark.createDataFrame([(json.dumps(result, sort_keys=True),)], ["value"]).write.mode("overwrite").text(
        THRESHOLD_TMP
    )
    print(f"Threshold metadata saved to {THRESHOLD_TMP}")
    spark.stop()
    return 0 if all(item["status"] == "feasible" for item in family_results.values()) else 2


if __name__ == "__main__":
    raise SystemExit(main())
