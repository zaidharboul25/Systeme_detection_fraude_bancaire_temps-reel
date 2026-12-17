"""Evaluate both tuned model families once on the chronological test split."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.mllib.evaluation import BinaryClassificationMetrics
from pyspark.sql import SparkSession, functions as F, types as T

from train import FEATURES, MODEL_PATHS, chronological_ranges, load_joined, select_range


THRESHOLD_TMP = "hdfs://namenode:9000/tmp/fraud_v1_threshold_metadata"
SMOKE_ROWS_TMP = "hdfs://namenode:9000/tmp/fraud_v1_test_smoke_rows"
METRICS_PATH = Path("/workspace/docs/model_metrics.md")
BOOTSTRAP_RESAMPLES = 1000
BOOTSTRAP_SEED = 20261217
positive_probability = F.udf(lambda vector: float(vector[1]), T.DoubleType())


def auc_pr_trapezoid(labels, scores):
    labels = np.asarray(labels, dtype=np.int8)
    scores = np.asarray(scores, dtype=np.float64)
    positives = int(labels.sum())
    if positives == 0:
        return 0.0
    order = np.argsort(-scores, kind="mergesort")
    sorted_scores = scores[order]
    sorted_labels = labels[order]
    ends = np.flatnonzero(np.r_[sorted_scores[1:] != sorted_scores[:-1], True])
    cumulative_tp = np.cumsum(sorted_labels)[ends]
    cumulative_fp = (ends + 1) - cumulative_tp
    recall = np.r_[0.0, cumulative_tp / positives]
    precision = np.r_[1.0, cumulative_tp / (cumulative_tp + cumulative_fp)]
    return float(np.trapz(precision, recall))


def bootstrap_intervals(labels, scores, threshold):
    labels = np.asarray(labels, dtype=np.int8)
    scores = np.asarray(scores, dtype=np.float64)
    rng = np.random.default_rng(BOOTSTRAP_SEED)
    recall_samples = np.empty(BOOTSTRAP_RESAMPLES)
    precision_samples = np.empty(BOOTSTRAP_RESAMPLES)
    auc_samples = np.empty(BOOTSTRAP_RESAMPLES)
    n = len(labels)
    for i in range(BOOTSTRAP_RESAMPLES):
        indices = rng.integers(0, n, size=n)
        sampled_labels = labels[indices]
        sampled_scores = scores[indices]
        predicted = sampled_scores >= threshold
        tp = int(np.count_nonzero(predicted & (sampled_labels == 1)))
        fp = int(np.count_nonzero(predicted & (sampled_labels == 0)))
        fn = int(np.count_nonzero(~predicted & (sampled_labels == 1)))
        recall_samples[i] = tp / (tp + fn) if tp + fn else 0.0
        precision_samples[i] = tp / (tp + fp) if tp + fp else 0.0
        auc_samples[i] = auc_pr_trapezoid(sampled_labels, sampled_scores)

    def interval(values):
        low, high = np.percentile(values, [2.5, 97.5], method="linear")
        return [float(low), float(high)]

    return {
        "recall": interval(recall_samples),
        "precision": interval(precision_samples),
        "auc_pr": interval(auc_samples),
    }


def spark_auc_pr(rows, spark):
    rdd = spark.sparkContext.parallelize(
        [(float(row.fraud_probability), float(row.label)) for row in rows]
    )
    return float(BinaryClassificationMetrics(rdd).areaUnderPR)


def fmt(value):
    return f"{value:.4f}"


def main() -> int:
    spark = SparkSession.builder.appName("fraud-model-v1-final-test").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    threshold_rows = spark.read.text(THRESHOLD_TMP).collect()
    threshold_metadata = json.loads(threshold_rows[0].value)
    selected_family = threshold_metadata["selected_model"]
    costs = threshold_metadata

    joined = load_joined(spark)
    ranges = chronological_ranges(joined)

    # Verify the bootstrap implementation against Spark's metric on validation before opening test labels.
    validation_path = (
        "hdfs://namenode:9000/tmp/fraud_v1_random_forest_validation_scores"
        if selected_family == "RandomForest"
        else "hdfs://namenode:9000/tmp/fraud_v1_logistic_validation_scores"
    )
    validation_rows = spark.read.parquet(validation_path).select("label", "fraud_probability").collect()
    validation_labels = [int(row.label) for row in validation_rows]
    validation_scores = [float(row.fraud_probability) for row in validation_rows]
    custom_validation_auc = auc_pr_trapezoid(validation_labels, validation_scores)
    spark_validation_auc = spark_auc_pr(validation_rows, spark)
    print(
        f"Validation AUC-PR implementation check: Spark={spark_validation_auc:.6f}, "
        f"bootstrap estimator={custom_validation_auc:.6f}"
    )
    if abs(custom_validation_auc - spark_validation_auc) > 0.01:
        raise RuntimeError("Bootstrap AUC-PR estimator does not match Spark's validation metric within 0.01")

    event_minute = F.date_trunc("minute", F.col("event_ts"))
    burst_counts = (
        joined.withColumn("_minute", event_minute)
        .groupBy("id_client", "_minute")
        .count()
        .withColumnRenamed("count", "tx_in_minute")
    )
    with_burst = (
        joined.withColumn("_minute", event_minute)
        .join(burst_counts, ["id_client", "_minute"], "left")
        .withColumn("burst_flag", (F.col("tx_in_minute") > 2).cast("int"))
    )
    test = select_range(with_burst, ranges["test"]).cache()
    test_n = test.count()
    test_frauds = int(test.agg(F.sum("label")).first()[0])
    print(f"Final test split opened: rows={test_n:,}, frauds={test_frauds:,}, date_range={ranges['test']}")

    test.orderBy("id_transaction").limit(100).select(*FEATURES).write.mode("overwrite").parquet(SMOKE_ROWS_TMP)
    model_metrics = {}
    test_results_by_family = {}
    for family, path in MODEL_PATHS.items():
        pipeline = PipelineModel.load(path)
        threshold = float(threshold_metadata["models"][family]["threshold"])
        scored = pipeline.transform(test).select(
            "id_transaction",
            "event_ts",
            "label",
            "hour_of_day",
            "canal",
            "pays",
            "categorie",
            "burst_flag",
            positive_probability("probability").alias("fraud_probability"),
        )
        rows = scored.collect()
        labels = np.asarray([int(row.label) for row in rows], dtype=np.int8)
        scores = np.asarray([float(row.fraud_probability) for row in rows], dtype=np.float64)
        predicted = scores >= threshold
        tp = int(np.count_nonzero(predicted & (labels == 1)))
        fp = int(np.count_nonzero(predicted & (labels == 0)))
        fn = int(np.count_nonzero(~predicted & (labels == 1)))
        tn = int(np.count_nonzero(~predicted & (labels == 0)))
        recall = tp / (tp + fn) if tp + fn else 0.0
        precision = tp / (tp + fp) if tp + fp else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        auc_pr = auc_pr_trapezoid(labels, scores)
        spark_test_auc = spark_auc_pr(rows, spark)
        intervals = bootstrap_intervals(labels, scores, threshold)
        cost = costs["C_fn"] * fn + costs["C_fp"] * fp
        model_metrics[family] = {
            "threshold": threshold,
            "auc_pr": auc_pr,
            "spark_auc_pr": spark_test_auc,
            "recall": recall,
            "precision": precision,
            "f1": f1,
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "tn": tn,
            "cost": cost,
            "bootstrap_95ci": intervals,
        }
        test_results_by_family[family] = rows
        print(
            f"TEST {family}: threshold={threshold:.6f}, AUC-PR={auc_pr:.6f} "
            f"(Spark={spark_test_auc:.6f}), recall={recall:.6f}, precision={precision:.6f}, "
            f"F1={f1:.6f}, confusion=(TN={tn}, FP={fp}, FN={fn}, TP={tp}), cost={cost:.0f}"
        )
        print(f"  Bootstrap 95% CI: recall={intervals['recall']}, precision={intervals['precision']}, AUC-PR={intervals['auc_pr']}")

    selected_metrics = model_metrics[selected_family]
    selected_rows = test_results_by_family[selected_family]
    selected_threshold = selected_metrics["threshold"]
    segment_masks = {"hour<5 & canal=en_ligne": [], "pays!=MA": [], "burst-flagged": [], "none of these": []}
    missed_by_category = {}
    for row in selected_rows:
        actual = int(row.label)
        score = float(row.fraud_probability)
        missed = actual == 1 and score < selected_threshold
        is_a = int(row.hour_of_day) < 5 and row.canal == "en_ligne"
        is_b = row.pays != "MA"
        is_c = int(row.burst_flag) == 1
        memberships = {
            "hour<5 & canal=en_ligne": is_a,
            "pays!=MA": is_b,
            "burst-flagged": is_c,
            "none of these": not (is_a or is_b or is_c),
        }
        for name, member in memberships.items():
            if member:
                segment_masks[name].append((actual, missed))
        if missed:
            category = str(row.categorie)
            missed_by_category[category] = missed_by_category.get(category, 0) + 1

    segment_metrics = {}
    print(f"Test segment recall for selected model ({selected_family}):")
    for name, values in segment_masks.items():
        frauds = sum(actual for actual, _ in values)
        missed = sum(flag for _, flag in values)
        recall = (frauds - missed) / frauds if frauds else None
        segment_metrics[name] = {"rows": len(values), "frauds": frauds, "missed": missed, "recall": recall}
        recall_text = f"{recall:.6f}" if recall is not None else "n/a (no fraud cases)"
        print(f"  {name}: rows={len(values):,}, frauds={frauds}, missed={missed}, recall={recall_text}")
    if missed_by_category:
        max_missed = max(missed_by_category.values())
        worst_categories = sorted(name for name, count in missed_by_category.items() if count == max_missed)
        print(f"False negatives by category: {dict(sorted(missed_by_category.items()))}")
        category_statement = f"By transaction category, most misses: {', '.join(worst_categories)} ({max_missed} false negatives each)."
    else:
        category_statement = "No false negatives on the test split."
    max_segment_missed = max(values["missed"] for values in segment_metrics.values())
    worst_segments = sorted(name for name, values in segment_metrics.items() if values["missed"] == max_segment_missed)
    segment_statement = (
        f"By requested segment, most misses: {', '.join(worst_segments)} "
        f"({max_segment_missed} false negatives)."
    )
    missed_statement = f"{segment_statement} {category_statement}"
    print(segment_statement)
    print(missed_statement)
    print(f"Smoke scorer source snapshot: {SMOKE_ROWS_TMP} (100 test feature rows; labels excluded)")

    lines = [
        "# Model Evaluation (v1)",
        "",
        "",
    ]
    lines[-1] = (
        f"- Temporal split by payload date: train `{ranges['train'][0]}`–`{ranges['train'][1]}`, "
        f"validation `{ranges['validation'][0]}`–`{ranges['validation'][1]}`, "
        f"test `{ranges['test'][0]}`–`{ranges['test'][1]}` ({test_n:,} rows, {test_frauds} frauds)."
    )
    lines.extend(
        [
            f"- Validation-selected model: **{selected_family}** (validation AUC-PR `{threshold_metadata['models'][selected_family]['validation_auc_pr']:.6f}`).",
            f"- Business cost: `C_fn={costs['C_fn']}`, `C_fp={costs['C_fp']}`; threshold constraint: recall ≥ `{costs['min_recall']:.2f}` on validation.",
            "- Test confidence intervals use percentile bootstrap, 1,000 resamples, seed `20261217`; the test split was scored once for both finalists.",
            "",
            "## Final Test Metrics",
            "",
            "| Model | Threshold | AUC-PR (95% CI) | Recall (95% CI) | Precision (95% CI) | F1 | TP | FP | FN | TN | Cost |",
            "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
    )
    for family, metrics in model_metrics.items():
        ci = metrics["bootstrap_95ci"]
        lines.append(
            f"| {family} | {metrics['threshold']:.6f} | {fmt(metrics['auc_pr'])} [{fmt(ci['auc_pr'][0])}, {fmt(ci['auc_pr'][1])}] "
            f"| {fmt(metrics['recall'])} [{fmt(ci['recall'][0])}, {fmt(ci['recall'][1])}] "
            f"| {fmt(metrics['precision'])} [{fmt(ci['precision'][0])}, {fmt(ci['precision'][1])}] "
            f"| {fmt(metrics['f1'])} | {metrics['tp']} | {metrics['fp']} | {metrics['fn']} | {metrics['tn']} | {metrics['cost']:.0f} |"
        )
    lines.extend(
        [
            "",
            f"## Selected Model Segment Recall ({selected_family})",
            "",
            "| Segment | Rows | Frauds | Missed frauds | Recall |",
            "|---|---:|---:|---:|---:|",
        ]
    )
    for name, values in segment_metrics.items():
        recall_text = f"{values['recall']:.6f}" if values["recall"] is not None else "n/a (no fraud cases)"
        lines.append(f"| {name} | {values['rows']} | {values['frauds']} | {values['missed']} | {recall_text} |")
    lines.extend(["", missed_statement, "", "## Validation Thresholds", "", "| Model | Validation AUC-PR | Threshold | Recall | Precision | Cost | Status |", "|---|---:|---:|---:|---:|---:|---|"])
    for family, info in threshold_metadata["models"].items():
        lines.append(
            f"| {family} | {info['validation_auc_pr']:.6f} | {info['threshold']:.6f} | "
            f"{info['validation_recall']:.6f} | {info['validation_precision']:.6f} | {info['validation_cost']:.0f} | {info['status']} |"
        )
    METRICS_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"Wrote {METRICS_PATH}")

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
