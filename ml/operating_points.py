"""Compute validation-selected operating points (0.95/0.90/0.85/0.80) and test 95% CIs for /models/v2."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F, types as T

from evaluate import BOOTSTRAP_RESAMPLES, BOOTSTRAP_SEED, auc_pr_trapezoid, bootstrap_intervals
from train import chronological_ranges, load_joined, select_range


MODEL_PATH = "hdfs://namenode:9000/models/v2"
OPERATING_POINTS_HDFS = "hdfs://namenode:9000/tmp/fraud_v2_operating_points.json"
METRICS_PATH = Path("/workspace/docs/model_metrics.md")
CURVE_DATA_PATH = Path("/workspace/docs/pr_curve_data.json")
TARGET_RECALLS = (0.95, 0.90, 0.85, 0.80)
positive_probability = F.udf(lambda vector: float(vector[1]), T.DoubleType())


def pr_curve(labels, scores, max_points=500):
    labels = np.asarray(labels, dtype=np.int8)
    scores = np.asarray(scores, dtype=np.float64)
    positives = int(labels.sum())
    order = np.argsort(-scores, kind="mergesort")
    sorted_scores = scores[order]
    sorted_labels = labels[order]
    ends = np.flatnonzero(np.r_[sorted_scores[1:] != sorted_scores[:-1], True])
    tp = np.cumsum(sorted_labels)[ends]
    fp = ends + 1 - tp
    recall = np.r_[0.0, tp / positives]
    precision = np.r_[1.0, tp / (tp + fp)]
    if len(recall) > max_points:
        selected = np.unique(np.linspace(0, len(recall) - 1, max_points).astype(int))
        recall, precision = recall[selected], precision[selected]
    return {"recall": recall.tolist(), "precision": precision.tolist()}


def metrics(labels, scores, threshold):
    pred = scores >= threshold
    tp = int(np.count_nonzero(pred & (labels == 1)))
    fp = int(np.count_nonzero(pred & (labels == 0)))
    fn = int(np.count_nonzero(~pred & (labels == 1)))
    tn = int(np.count_nonzero(~pred & (labels == 0)))
    recall = tp / (tp + fn) if tp + fn else 0.0
    precision = tp / (tp + fp) if tp + fp else 0.0
    f1 = 2 * recall * precision / (recall + precision) if recall + precision else 0.0
    n = len(labels)
    return {
        "recall": recall,
        "precision": precision,
        "f1": f1,
        "alerts_per_1000": (tp + fp) / n * 1000.0,
        "false_positives": fp,
        "cost": 500 * fn + 10 * fp,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
    }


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
    spark = SparkSession.builder.appName("fraud-model-v2-operating-points").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    joined = load_joined(spark)
    ranges = chronological_ranges(joined)
    model = PipelineModel.load(MODEL_PATH)

    scores_by_split = {}
    curves = {}
    for split in ("validation", "test"):
        rows = (
            model.transform(select_range(joined, ranges[split]))
            .select("label", positive_probability("probability").alias("fraud_probability"))
            .collect()
        )
        labels = np.asarray([int(row.label) for row in rows], dtype=np.int8)
        scores = np.asarray([float(row.fraud_probability) for row in rows], dtype=np.float64)
        scores_by_split[split] = (labels, scores)
        curves[split] = pr_curve(labels, scores)
        print(
            f"{split}: rows={len(labels):,}, frauds={int(labels.sum())}, fraud_rate={labels.mean():.4%}"
        )

    test_labels, test_scores = scores_by_split["test"]
    test_auc_pr = auc_pr_trapezoid(test_labels, test_scores)

    operating_rows = []
    for target in TARGET_RECALLS:
        val_labels, val_scores = scores_by_split["validation"]
        candidate_thresholds = np.unique(np.r_[0.0, val_scores])
        feasible = []
        for threshold in candidate_thresholds:
            val_stats = metrics(val_labels, val_scores, float(threshold))
            if val_stats["recall"] >= target:
                feasible.append((float(threshold), val_stats))
        threshold, validation_stats = max(feasible, key=lambda item: item[0])
        test_stats = metrics(test_labels, test_scores, threshold)
        ci = bootstrap_intervals(test_labels, test_scores, threshold)
        test_stats["recall_bootstrap_95_ci"] = ci["recall"]
        test_stats["precision_bootstrap_95_ci"] = ci["precision"]
        test_stats["auc_pr"] = test_auc_pr
        test_stats["auc_pr_bootstrap_95_ci"] = ci["auc_pr"]

        row = {
            "target_recall": target,
            "threshold": threshold,
            "validation": validation_stats,
            "test": test_stats,
        }
        operating_rows.append(row)
        print(
            f"target_recall={target:.2f}, threshold={threshold:.6f} | "
            f"VAL P={validation_stats['precision']:.6f} R={validation_stats['recall']:.6f} "
            f"F1={validation_stats['f1']:.6f} alerts/1000={validation_stats['alerts_per_1000']:.2f} "
            f"FP={validation_stats['false_positives']} cost={validation_stats['cost']} | "
            f"TEST P={test_stats['precision']:.6f} [{ci['precision'][0]:.6f}, {ci['precision'][1]:.6f}] "
            f"R={test_stats['recall']:.6f} [{ci['recall'][0]:.6f}, {ci['recall'][1]:.6f}] "
            f"F1={test_stats['f1']:.6f} alerts/1000={test_stats['alerts_per_1000']:.2f} "
            f"FP={test_stats['false_positives']} cost={test_stats['cost']}"
        )

    CURVE_DATA_PATH.write_text(json.dumps(curves, indent=2) + "\n", encoding="utf-8")
    summary_payload = {
        "model_version": "v2",
        "model_path": "/models/v2",
        "bootstrap_resamples": BOOTSTRAP_RESAMPLES,
        "bootstrap_seed": BOOTSTRAP_SEED,
        "test_auc_pr": {
            "estimate": test_auc_pr,
            "bootstrap_95_ci": operating_rows[0]["test"]["auc_pr_bootstrap_95_ci"],
        },
        "operating_points": {f"{row['target_recall']:.2f}": row for row in operating_rows},
    }
    write_hdfs_json(spark, OPERATING_POINTS_HDFS, summary_payload)

    with open(METRICS_PATH, "a", encoding="utf-8") as stream:
        stream.write("\n## Active Model `v2` Operating Points (Step 4c)\n\n")
        stream.write(
            "Each threshold is selected on validation (`2026-05-08`–`2026-06-03`) as the highest threshold achieving the target validation recall, then evaluated unchanged on test (`2026-06-04`–`2026-06-30`, 7,552 rows, 111 frauds). Test recall and precision 95% confidence intervals use 1,000 percentile bootstrap resamples (seed `20261217`).\n\n"
        )
        stream.write(
            "| Target val recall | Threshold | Val Precision | Val Recall | Test Precision (95% CI) | Test Recall (95% CI) | Test F1 | Test Alerts / 1000 | Test FP | Test Cost |\n"
            "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n"
        )
        for row in operating_rows:
            v = row["validation"]
            t = row["test"]
            r_ci = t["recall_bootstrap_95_ci"]
            p_ci = t["precision_bootstrap_95_ci"]
            stream.write(
                f"| {row['target_recall']:.2f} | {row['threshold']:.6f} "
                f"| {v['precision']:.6f} | {v['recall']:.6f} "
                f"| {t['precision']:.6f} [{p_ci[0]:.6f}, {p_ci[1]:.6f}] "
                f"| {t['recall']:.6f} [{r_ci[0]:.6f}, {r_ci[1]:.6f}] "
                f"| {t['f1']:.6f} | {t['alerts_per_1000']:.2f} | {t['false_positives']} | {t['cost']} |\n"
            )
    print(f"Saved v2 operating points -> {OPERATING_POINTS_HDFS}")
    print(f"Updated PR curve data -> {CURVE_DATA_PATH}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
