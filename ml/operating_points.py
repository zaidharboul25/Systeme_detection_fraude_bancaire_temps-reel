"""Compare four validation-recall operating points for the saved full RandomForest."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F, types as T

from train import chronological_ranges, load_joined, select_range


MODEL_PATH = "hdfs://namenode:9000/models/v1"
METADATA_PATH = "hdfs://namenode:9000/models/v1/metadata.json"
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
        "fn": fn,
    }


def main() -> int:
    spark = SparkSession.builder.appName("fraud-model-v1-operating-points").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    meta_lines = spark.read.text(METADATA_PATH).collect()
    metadata = json.loads("\n".join(row.value for row in meta_lines))
    unchanged_threshold = float(metadata["threshold"])
    joined = load_joined(spark)
    ranges = chronological_ranges(joined)
    model = PipelineModel.load(MODEL_PATH)

    scores_by_split = {}
    curves = {}
    for split in ("validation", "test"):
        rows = model.transform(select_range(joined, ranges[split])).select(
            "label", positive_probability("probability").alias("fraud_probability")
        ).collect()
        labels = np.asarray([int(row.label) for row in rows], dtype=np.int8)
        scores = np.asarray([float(row.fraud_probability) for row in rows], dtype=np.float64)
        scores_by_split[split] = (labels, scores)
        curves[split] = pr_curve(labels, scores)
        print(f"{split}: rows={len(labels):,}, frauds={int(labels.sum())}, fraud_rate={labels.mean():.4%}")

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
        test_stats = metrics(*scores_by_split["test"], threshold)
        row = {
            "target_recall": target,
            "threshold": threshold,
            "validation": validation_stats,
            "test": test_stats,
        }
        operating_rows.append(row)
        print(
            f"target_recall={target:.2f}, threshold={threshold:.6f} | "
            f"VALIDATION P={validation_stats['precision']:.6f} R={validation_stats['recall']:.6f} "
            f"F1={validation_stats['f1']:.6f} alerts/1000={validation_stats['alerts_per_1000']:.2f} "
            f"FP={validation_stats['false_positives']} cost={validation_stats['cost']} | "
            f"TEST P={test_stats['precision']:.6f} R={test_stats['recall']:.6f} "
            f"F1={test_stats['f1']:.6f} alerts/1000={test_stats['alerts_per_1000']:.2f} "
            f"FP={test_stats['false_positives']} cost={test_stats['cost']}"
        )

    CURVE_DATA_PATH.write_text(json.dumps(curves, indent=2) + "\n", encoding="utf-8")
    with open(METRICS_PATH, "a", encoding="utf-8") as stream:
        stream.write("\n## Full Model Operating Points (Step 4b)\n\n")
        stream.write("Each threshold is selected on validation as the highest threshold meeting the target recall, then evaluated unchanged on test. `alerts/1000` counts all alerts per 1,000 transactions.\n\n")
        stream.write("| Target validation recall | Threshold | Split | Precision | Recall | F1 | Alerts / 1000 | FP | Cost |\n|---:|---:|---|---:|---:|---:|---:|---:|---:|\n")
        for row in operating_rows:
            for split in ("validation", "test"):
                item = row[split]
                stream.write(
                    f"| {row['target_recall']:.2f} | {row['threshold']:.6f} | {split} "
                    f"| {item['precision']:.6f} | {item['recall']:.6f} | {item['f1']:.6f} "
                    f"| {item['alerts_per_1000']:.2f} | {item['false_positives']} | {item['cost']} |\n"
                )
    print(f"Wrote curve coordinates to {CURVE_DATA_PATH}")
    print(f"Saved threshold remains unchanged: {unchanged_threshold:.12f}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
