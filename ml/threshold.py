"""Finalize /models/v2 thresholds (primary=0.90 val recall, high_severity=0.80 val recall) and metadata."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession

from train import FEATURES


OPERATING_POINTS_HDFS = "hdfs://namenode:9000/tmp/fraud_v2_operating_points.json"
V2_METADATA_HDFS = "hdfs://namenode:9000/models/v2/metadata.json"
V2_METADATA_LOCAL = Path("/workspace/ml/model_v2_metadata.json")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--git-hash", required=True, help="Current repository git commit hash")
    parser.add_argument("--primary-target-recall", default="0.90")
    parser.add_argument("--high-severity-target-recall", default="0.80")
    return parser.parse_args()


def read_hdfs_json(spark: SparkSession, hdfs_uri: str) -> dict:
    lines = [row["value"] for row in spark.read.text(hdfs_uri).collect()]
    return json.loads("\n".join(lines))


def write_hdfs_json(spark: SparkSession, hdfs_uri: str, payload: dict) -> None:
    conf = spark._jsc.hadoopConfiguration()
    target = spark._jvm.org.apache.hadoop.fs.Path(hdfs_uri)
    fs = target.getFileSystem(conf)
    writer = spark._jvm.java.io.OutputStreamWriter(
        fs.create(target, True), spark._jvm.java.nio.charset.StandardCharsets.UTF_8
    )
    writer.write(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    writer.close()


def format_test_block(op_point: dict, auc_block: dict, resamples: int, seed: int) -> dict:
    t = op_point["test"]
    return {
        "validation_target_recall": float(op_point["target_recall"]),
        "threshold": float(op_point["threshold"]),
        "auc_pr": {
            "estimate": float(auc_block["estimate"]),
            "bootstrap_95_ci": list(auc_block["bootstrap_95_ci"]),
        },
        "recall": {
            "estimate": float(t["recall"]),
            "bootstrap_95_ci": list(t["recall_bootstrap_95_ci"]),
        },
        "precision": {
            "estimate": float(t["precision"]),
            "bootstrap_95_ci": list(t["precision_bootstrap_95_ci"]),
        },
        "f1": float(t["f1"]),
        "alerts_per_1000": float(t["alerts_per_1000"]),
        "confusion_matrix": {
            "tn": int(t["tn"]),
            "fp": int(t["fp"]),
            "fn": int(t["fn"]),
            "tp": int(t["tp"]),
        },
        "business_cost": float(t["cost"]),
        "bootstrap_resamples": int(resamples),
        "bootstrap_seed": int(seed),
    }


def main() -> int:
    args = parse_args()
    if len(FEATURES) != 25 or "is_merchant_cat_mismatch" in FEATURES or "categorie" not in FEATURES:
        raise RuntimeError(f"Unexpected v2 feature list ({len(FEATURES)} features): {FEATURES}")

    spark = SparkSession.builder.appName("fraud-model-v2-finalize-thresholds").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    op_summary = read_hdfs_json(spark, OPERATING_POINTS_HDFS)
    op_points = op_summary["operating_points"]
    primary_op = op_points[args.primary_target_recall]
    high_sev_op = op_points[args.high_severity_target_recall]

    metadata = json.loads(V2_METADATA_LOCAL.read_text(encoding="utf-8"))
    primary_threshold = float(primary_op["threshold"])
    high_severity_threshold = float(high_sev_op["threshold"])
    if not high_severity_threshold > primary_threshold:
        raise RuntimeError("high_severity_threshold must be strictly higher than primary threshold")

    auc_block = op_summary["test_auc_pr"]
    resamples = int(op_summary["bootstrap_resamples"])
    seed = int(op_summary["bootstrap_seed"])

    primary_test = format_test_block(primary_op, auc_block, resamples, seed)
    high_sev_test = format_test_block(high_sev_op, auc_block, resamples, seed)

    metadata["active_model"] = True
    metadata["features"] = FEATURES
    metadata["feature_count"] = len(FEATURES)
    metadata["training_code_git_hash"] = args.git_hash
    metadata["threshold"] = primary_threshold
    metadata["high_severity_threshold"] = high_severity_threshold
    metadata["threshold_selection"] = {
        "method": "highest validation threshold meeting target validation recall (chosen at 0.90 to absorb validation->test temporal shrinkage; 0.80 used for high_severity_threshold)",
        "C_fn": 500.0,
        "C_fp": 10.0,
        "primary": {
            "validation_target_recall": 0.90,
            "threshold": primary_threshold,
            "validation_recall": float(primary_op["validation"]["recall"]),
            "validation_precision": float(primary_op["validation"]["precision"]),
            "validation_f1": float(primary_op["validation"]["f1"]),
            "validation_alerts_per_1000": float(primary_op["validation"]["alerts_per_1000"]),
            "validation_cost": float(primary_op["validation"]["cost"]),
        },
        "high_severity": {
            "validation_target_recall": 0.80,
            "threshold": high_severity_threshold,
            "validation_recall": float(high_sev_op["validation"]["recall"]),
            "validation_precision": float(high_sev_op["validation"]["precision"]),
            "validation_f1": float(high_sev_op["validation"]["f1"]),
            "validation_alerts_per_1000": float(high_sev_op["validation"]["alerts_per_1000"]),
            "validation_cost": float(high_sev_op["validation"]["cost"]),
        },
    }
    metadata["test_metrics"] = primary_test
    metadata["high_severity_test_metrics"] = high_sev_test

    V2_METADATA_LOCAL.write_text(
        json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    write_hdfs_json(spark, V2_METADATA_HDFS, metadata)

    print(
        f"Updated /models/v2/metadata.json: threshold={primary_threshold:.12f} (val target 0.90), "
        f"high_severity_threshold={high_severity_threshold:.12f} (val target 0.80), "
        f"features={len(FEATURES)}, git_hash={args.git_hash}"
    )
    print(
        f"  Primary test: recall={primary_test['recall']['estimate']:.6f} "
        f"CI={primary_test['recall']['bootstrap_95_ci']}, "
        f"precision={primary_test['precision']['estimate']:.6f} "
        f"CI={primary_test['precision']['bootstrap_95_ci']}, "
        f"alerts/1000={primary_test['alerts_per_1000']:.2f}"
    )
    print(
        f"  High-severity test: recall={high_sev_test['recall']['estimate']:.6f} "
        f"CI={high_sev_test['recall']['bootstrap_95_ci']}, "
        f"precision={high_sev_test['precision']['estimate']:.6f} "
        f"CI={high_sev_test['precision']['bootstrap_95_ci']}, "
        f"alerts/1000={high_sev_test['alerts_per_1000']:.2f}"
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
