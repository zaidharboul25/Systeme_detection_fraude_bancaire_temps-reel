"""Run feature leakage, shuffled-label, baseline, and forest diagnostics on active /models/v2."""

from __future__ import annotations

import random

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (
    LogisticRegression,
    RandomForestClassificationModel,
    RandomForestClassifier,
)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.mllib.evaluation import BinaryClassificationMetrics
from pyspark.sql import SparkSession, functions as F, types as T

from train import (
    CATEGORICAL_FEATURES,
    NUMERIC_FEATURES,
    chronological_ranges,
    load_joined,
    make_pipeline,
    select_range,
)


ACTIVE_MODEL_PATH = "hdfs://namenode:9000/models/v2"
RANDOM_SEED = 20261217
SPECIAL_FLAGS = ["hour_lt_5", "foreign_country", "burst_flag"]
SINGLE_FEATURE_AUPR_LIMIT = 0.50
HIGH_AUPR_WHITELIST = {
    "burst_flag": "Diagnostic only; it is derived from transaction counts and is excluded from model inputs.",
    "tx_count_prev_1h": "Allowed streaming feature; it counts prior events from HBase profils before the current event.",
}


def add_class_weights(train):
    counts = {int(row["label"]): int(row["count"]) for row in train.groupBy("label").count().collect()}
    total = sum(counts.values())
    class_weights = {label: total / (2.0 * count) for label, count in counts.items()}
    return train.withColumn(
        "classWeight", F.when(F.col("label") == 1.0, class_weights[1]).otherwise(class_weights[0])
    )


def make_single_feature_pipeline(feature, numeric):
    if numeric:
        imputed = f"{feature}__imputed"
        imputer = Imputer(strategy="median", inputCols=[feature], outputCols=[imputed])
        assembler_inputs = [imputed]
        stages = [imputer]
    else:
        indexed = f"{feature}__index"
        encoded = f"{feature}__onehot"
        indexer = StringIndexer(inputCol=feature, outputCol=indexed, handleInvalid="keep")
        encoder = OneHotEncoder(
            inputCols=[indexed], outputCols=[encoded], handleInvalid="keep", dropLast=False
        )
        assembler_inputs = [encoded]
        stages = [indexer, encoder]
    assembler = VectorAssembler(
        inputCols=assembler_inputs, outputCol="singleFeatureVector", handleInvalid="keep"
    )
    scaler = StandardScaler(
        inputCol="singleFeatureVector", outputCol="features", withMean=False, withStd=True
    )
    lr = LogisticRegression(
        labelCol="label", featuresCol="features", weightCol="classWeight", maxIter=80, regParam=0.01
    )
    return Pipeline(stages=[*stages, assembler, scaler, lr])


def binary_auc_pr(frame, score_col):
    pairs = frame.select(score_col, "label").rdd.map(lambda row: (float(row[0]), float(row[1])))
    return float(BinaryClassificationMetrics(pairs).areaUnderPR)


def main() -> int:
    if "is_merchant_cat_mismatch" in NUMERIC_FEATURES or "is_merchant_cat_mismatch" in CATEGORICAL_FEATURES:
        raise RuntimeError("is_merchant_cat_mismatch must not be present in v2 features")

    spark = SparkSession.builder.appName("fraud-model-v2-sanity").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    joined = load_joined(spark)
    ranges = chronological_ranges(joined)
    train = select_range(joined, ranges["train"]).cache()
    validation = select_range(joined, ranges["validation"]).cache()
    train = add_class_weights(train).cache()
    event_minute = F.date_trunc("minute", F.col("event_ts"))
    burst_counts = (
        joined.withColumn("_minute", event_minute)
        .groupBy("id_client", "_minute")
        .count()
        .withColumnRenamed("count", "tx_in_minute")
    )
    validation = (
        validation.withColumn("hour_lt_5", (F.col("hour_of_day") < 5).cast("double"))
        .withColumn("foreign_country", (F.col("pays") != "MA").cast("double"))
        .withColumn("_minute", event_minute)
        .join(burst_counts, ["id_client", "_minute"], "left")
        .withColumn("burst_flag", (F.col("tx_in_minute") > 2).cast("double"))
    )
    evaluator = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")

    print(
        f"Auditing v2 feature set ({len(NUMERIC_FEATURES)} numeric + {len(CATEGORICAL_FEATURES)} categorical = "
        f"{len(NUMERIC_FEATURES) + len(CATEGORICAL_FEATURES)} inputs)"
    )
    single_feature_scores = {}
    for feature in NUMERIC_FEATURES:
        model_1f = make_single_feature_pipeline(feature, numeric=True).fit(train)
        score = evaluator.evaluate(model_1f.transform(validation))
        single_feature_scores[feature] = score
        print(f"Single-feature validation AUC-PR: {feature}={score:.6f}")
    for feature in CATEGORICAL_FEATURES:
        model_1f = make_single_feature_pipeline(feature, numeric=False).fit(train)
        score = evaluator.evaluate(model_1f.transform(validation))
        single_feature_scores[feature] = score
        print(f"Single-feature validation AUC-PR: {feature}={score:.6f}")
    for feature in SPECIAL_FLAGS:
        score = binary_auc_pr(validation, feature)
        single_feature_scores[feature] = score
        print(f"Single-feature validation AUC-PR: {feature}={score:.6f}")

    high_scores = {
        feature: score
        for feature, score in single_feature_scores.items()
        if score > SINGLE_FEATURE_AUPR_LIMIT
    }
    unwhitelisted_high_scores = {
        feature: score for feature, score in high_scores.items() if feature not in HIGH_AUPR_WHITELIST
    }
    print(f"Single-feature AUC-PR > {SINGLE_FEATURE_AUPR_LIMIT:.2f}:")
    if high_scores:
        for feature, score in sorted(high_scores.items()):
            justification = HIGH_AUPR_WHITELIST.get(feature)
            suffix = (
                f" [WHITELISTED: {justification}]" if justification else " [FAIL: not whitelisted]"
            )
            print(f"  {feature}={score:.6f}{suffix}")
    else:
        print("  none")

    model = PipelineModel.load(ACTIVE_MODEL_PATH)
    forest = next(
        (stage for stage in model.stages if isinstance(stage, RandomForestClassificationModel)),
        None,
    )
    if forest is None:
        raise RuntimeError("The active /models/v2 pipeline does not end with RandomForestClassificationModel")
    encoder = next(
        stage for stage in model.stages if stage.__class__.__name__ == "OneHotEncoderModel"
    )
    sizes = [int(size) for size in encoder.categorySizes]
    importances = forest.featureImportances.toArray()
    mapping = list(NUMERIC_FEATURES)
    for feature, size in zip(CATEGORICAL_FEATURES, sizes):
        mapping.extend([feature] * size)
    if len(mapping) != len(importances):
        mapping = list(NUMERIC_FEATURES)
        for feature, size in zip(CATEGORICAL_FEATURES, sizes):
            mapping.extend([feature] * (size + 1))
    if len(mapping) != len(importances):
        raise RuntimeError(
            f"Cannot map forest importance vector of length {len(importances)} "
            f"to numeric features and encoder category sizes {sizes}"
        )
    by_feature = {}
    for feature, importance in zip(mapping, importances):
        by_feature[feature] = by_feature.get(feature, 0.0) + float(importance)
    print("Forest v2 feature importances (summed by source input):")
    for feature, importance in sorted(by_feature.items(), key=lambda item: (-item[1], item[0])):
        print(f"  {feature}: {importance:.6f}")

    full_validation_auc = evaluator.evaluate(model.transform(validation))
    amount_auc = single_feature_scores["montant"]
    print(f"Amount-only baseline validation AUC-PR: {amount_auc:.6f}")
    print(f"Active v2 model validation AUC-PR: {full_validation_auc:.6f}")

    id_labels = [
        (row.id_transaction, float(row.label))
        for row in train.select("id_transaction", "label").collect()
    ]
    shuffled = [label for _, label in id_labels]
    random.Random(RANDOM_SEED).shuffle(shuffled)
    shuffled_labels = spark.createDataFrame(
        [(tx_id, label) for (tx_id, _), label in zip(id_labels, shuffled)],
        schema=T.StructType(
            [
                T.StructField("id_transaction", T.StringType()),
                T.StructField("label", T.DoubleType()),
            ]
        ),
    )
    shuffled_train = add_class_weights(
        train.drop("label", "classWeight").join(shuffled_labels, "id_transaction", "inner")
    )
    shuffled_classifier = RandomForestClassifier(
        labelCol="label",
        featuresCol="features",
        weightCol="classWeight",
        numTrees=forest.getNumTrees,
        maxDepth=forest.getOrDefault(forest.getParam("maxDepth")),
        maxBins=forest.getOrDefault(forest.getParam("maxBins")),
        seed=RANDOM_SEED,
    )
    shuffled_fit = make_pipeline(shuffled_classifier).fit(shuffled_train)
    shuffled_auc = evaluator.evaluate(shuffled_fit.transform(validation))
    validation_rate = float(validation.agg(F.avg("label")).first()[0])
    ratio = shuffled_auc / validation_rate if validation_rate else float("inf")
    print(
        f"Shuffled-label control: AUC-PR={shuffled_auc:.6f}, "
        f"validation fraud rate={validation_rate:.6f}, ratio={ratio:.3f}x"
    )

    failed = bool(unwhitelisted_high_scores) or not (0.5 <= ratio <= 2.0)
    if unwhitelisted_high_scores:
        print(
            f"STOP: unwhitelisted single-feature AUC-PR exceeds {SINGLE_FEATURE_AUPR_LIMIT:.2f}: "
            f"{unwhitelisted_high_scores}"
        )
    print("Sanity gate:", "STOP" if failed else "passed")
    spark.stop()
    return 2 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
