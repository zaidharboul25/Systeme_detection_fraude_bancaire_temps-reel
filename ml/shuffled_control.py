"""Repeat the shuffled-label sanity control with five fixed random seeds."""

from __future__ import annotations

import random
from pathlib import Path

import numpy as np
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import SparkSession, functions as F, types as T

from train import chronological_ranges, load_joined, make_pipeline, select_range


SEEDS = (20261217, 20261218, 20261219, 20261220, 20261221)
METRICS_PATH = Path("/workspace/docs/model_metrics.md")


def add_weights(frame):
    counts = {int(row["label"]): int(row["count"]) for row in frame.groupBy("label").count().collect()}
    total = sum(counts.values())
    weights = {label: total / (2.0 * count) for label, count in counts.items()}
    return frame.withColumn("classWeight", F.when(F.col("label") == 1.0, weights[1]).otherwise(weights[0]))


def main() -> int:
    spark = SparkSession.builder.appName("fraud-model-v1-shuffled-control-5-seeds").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    joined = load_joined(spark)
    ranges = chronological_ranges(joined)
    train = select_range(joined, ranges["train"]).cache()
    validation = select_range(joined, ranges["validation"]).cache()
    id_labels = [(row.id_transaction, float(row.label)) for row in train.select("id_transaction", "label").collect()]
    original_train = train.drop("label", "classWeight")
    evaluator = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
    validation_rate = float(validation.agg(F.avg("label")).first()[0])
    results = []

    for seed in SEEDS:
        shuffled = [label for _, label in id_labels]
        random.Random(seed).shuffle(shuffled)
        shuffled_labels = spark.createDataFrame(
            [(tx_id, label) for (tx_id, _), label in zip(id_labels, shuffled)],
            schema=T.StructType([T.StructField("id_transaction", T.StringType()), T.StructField("label", T.DoubleType())]),
        )
        shuffled_train = add_weights(original_train.join(shuffled_labels, "id_transaction", "inner"))
        classifier = RandomForestClassifier(
            labelCol="label",
            featuresCol="features",
            weightCol="classWeight",
            numTrees=60,
            maxDepth=8,
            maxBins=64,
            seed=20261217,
        )
        fitted = make_pipeline(classifier).fit(shuffled_train)
        auc_pr = evaluator.evaluate(fitted.transform(validation))
        results.append(auc_pr)
        print(f"seed={seed}: validation AUC-PR={auc_pr:.6f}")

    mean = float(np.mean(results))
    std = float(np.std(results, ddof=1))
    print(f"Validation fraud rate={validation_rate:.6f}")
    print(f"Shuffled controls (n={len(SEEDS)}): AUC-PR mean={mean:.6f}, sample std={std:.6f}")
    print(f"Difference from fraud rate: {mean - validation_rate:+.6f}")

    with open(METRICS_PATH, "a", encoding="utf-8") as stream:
        stream.write(
            "\n## Shuffled-Label Control (5 Seeds)\n\n"
            "Each run permutes training labels while preserving the exact training class counts, refits the selected RandomForest pipeline, and evaluates on the unchanged validation labels.\n\n"
            "| Shuffle seed | Validation AUC-PR |\n|---:|---:|\n"
        )
        for seed, auc_pr in zip(SEEDS, results):
            stream.write(f"| {seed} | {auc_pr:.6f} |\n")
        stream.write(
            f"\nValidation fraud rate: `{validation_rate:.6f}`. Shuffled AUC-PR mean: `{mean:.6f}`; sample standard deviation: `{std:.6f}`.\n"
        )
    print(f"Appended five-seed control to {METRICS_PATH}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
