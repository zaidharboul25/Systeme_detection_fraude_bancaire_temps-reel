"""Refit the v2 shuffled-label control (same code path as sanity.py) and dump validation scores for an AP cross-check."""

from __future__ import annotations

import random
import sys

from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassificationModel, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.mllib.evaluation import BinaryClassificationMetrics
from pyspark.sql import SparkSession, functions as F, types as T

from sanity import ACTIVE_MODEL_PATH, RANDOM_SEED, add_class_weights
from train import chronological_ranges, load_joined, make_pipeline, select_range

OUT = sys.argv[1] if len(sys.argv) > 1 else "/tmp/ap_scores"


def main() -> int:
    spark = SparkSession.builder.appName("fraud-model-v2-ap-dump").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    joined = load_joined(spark)
    ranges = chronological_ranges(joined)
    train = add_class_weights(select_range(joined, ranges["train"])).cache()
    validation = select_range(joined, ranges["validation"]).cache()

    forest = next(
        s for s in PipelineModel.load(ACTIVE_MODEL_PATH).stages if isinstance(s, RandomForestClassificationModel)
    )
    id_labels = [(r.id_transaction, float(r.label)) for r in train.select("id_transaction", "label").collect()]
    shuffled = [label for _, label in id_labels]
    random.Random(RANDOM_SEED).shuffle(shuffled)
    shuffled_labels = spark.createDataFrame(
        [(tx, lab) for (tx, _), lab in zip(id_labels, shuffled)],
        schema=T.StructType([T.StructField("id_transaction", T.StringType()), T.StructField("label", T.DoubleType())]),
    )
    shuffled_train = add_class_weights(train.drop("label", "classWeight").join(shuffled_labels, "id_transaction", "inner"))
    classifier = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        weightCol="classWeight",
        numTrees=forest.getNumTrees,
        maxDepth=forest.getOrDefault(forest.getParam("maxDepth")),
        maxBins=forest.getOrDefault(forest.getParam("maxBins")),
        seed=RANDOM_SEED,
    )
    raw_scored = make_pipeline(classifier).fit(shuffled_train).transform(validation).cache()
    evaluator = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")
    print("spark BinaryClassificationEvaluator areaUnderPR (rawPrediction):", evaluator.evaluate(raw_scored))
    scored = raw_scored.select(
        F.col("label"),
        F.udf(lambda v: float(v[1]), T.DoubleType())("rawPrediction").alias("raw1"),
        F.udf(lambda v: float(v[1]), T.DoubleType())("probability").alias("prob1"),
    ).cache()

    pairs = scored.rdd.map(lambda r: (r.prob1, r.label))
    print("spark BinaryClassificationMetrics areaUnderPR (prob1):", BinaryClassificationMetrics(pairs).areaUnderPR)
    print("distinct prob1 values:", scored.select("prob1").distinct().count(), "rows:", scored.count())
    scored.coalesce(1).write.mode("overwrite").option("header", True).csv(OUT)
    print("wrote", OUT)
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
