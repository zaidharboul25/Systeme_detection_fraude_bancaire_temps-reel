"""Tune weighted Spark ML v2 pipelines (is_merchant_cat_mismatch removed, categorie kept)."""

from __future__ import annotations

import itertools

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, functions as F, types as T


NUMERIC_FEATURES = [
    "montant",
    "log_montant",
    "hour_of_day",
    "day_of_week",
    "is_night_tx",
    "is_foreign_country",
    "is_away_from_home_city",
    "age_client",
    "account_tenure_days",
    "prior_tx_count",
    "prior_avg_amount",
    "avg_amount_prev_5",
    "max_amount_prev_5",
    "amount_to_prev5_ratio",
    "time_since_prev_tx_sec",
    "is_city_changed_vs_prev",
    "tx_count_prev_1h",
    "tx_count_prev_24h",
    "distinct_cities_prev_24h",
]
CATEGORICAL_FEATURES = ["categorie", "canal", "pays", "type_carte", "segment_client", "ville"]
FEATURES = NUMERIC_FEATURES + CATEGORICAL_FEATURES
MODEL_TMP = "hdfs://namenode:9000/tmp/fraud_v2_candidate"
MODEL_PATHS = {
    "LogisticRegression": "hdfs://namenode:9000/tmp/fraud_v2_logistic_candidate",
    "RandomForest": "hdfs://namenode:9000/tmp/fraud_v2_random_forest_candidate",
}
VALIDATION_PATHS = {
    "LogisticRegression": "hdfs://namenode:9000/tmp/fraud_v2_logistic_validation_scores",
    "RandomForest": "hdfs://namenode:9000/tmp/fraud_v2_random_forest_validation_scores",
}


def load_joined(spark: SparkSession):
    gold = spark.read.parquet("hdfs://namenode:9000/datalake/gold/features_client")
    tx_schema = T.StructType(
        [
            T.StructField("id_transaction", T.StringType()),
            T.StructField("ts", T.StringType()),
            T.StructField("id_client", T.StringType()),
            T.StructField("id_commercant", T.StringType()),
            T.StructField("categorie", T.StringType()),
            T.StructField("montant", T.DoubleType()),
            T.StructField("canal", T.StringType()),
            T.StructField("ville", T.StringType()),
            T.StructField("pays", T.StringType()),
            T.StructField("type_carte", T.StringType()),
            T.StructField("is_fraud", T.IntegerType()),
        ]
    )
    tx = (
        spark.read.option("header", "true")
        .schema(tx_schema)
        .csv("file:///workspace/data/raw/transactions_50000.csv")
        .select("id_transaction", F.col("ts").alias("event_ts_raw"), "ville")
    )
    labels = (
        spark.read.option("header", "true")
        .schema(
            T.StructType(
                [
                    T.StructField("id_transaction", T.StringType()),
                    T.StructField("is_fraud", T.IntegerType()),
                ]
            )
        )
        .csv("hdfs://namenode:9000/datalake/raw/labels/train_labels.csv")
        .select("id_transaction", F.col("is_fraud").alias("label"))
    )
    joined = (
        gold.drop("is_merchant_cat_mismatch")
        .join(tx.drop("is_fraud"), on="id_transaction", how="inner")
        .join(labels, on="id_transaction", how="inner")
        .withColumn("event_ts", F.to_timestamp("event_ts_raw", "yyyy-MM-dd'T'HH:mm:ss"))
        .withColumn("label", F.col("label").cast("double"))
    )
    for name in NUMERIC_FEATURES:
        joined = joined.withColumn(name, F.col(name).cast("double"))
    return joined


def chronological_ranges(joined):
    dates = [
        row[0]
        for row in joined.select(F.to_date("event_ts").alias("day"))
        .distinct()
        .orderBy("day")
        .collect()
    ]
    train_end = round(len(dates) * 0.70)
    validation_end = train_end + round(len(dates) * 0.15)
    return {
        "train": (dates[0], dates[train_end - 1]),
        "validation": (dates[train_end], dates[validation_end - 1]),
        "test": (dates[validation_end], dates[-1]),
    }


def select_range(joined, bounds):
    low, high = bounds
    return joined.filter(F.to_date("event_ts").between(F.lit(low), F.lit(high)))


def make_pipeline(classifier, numeric_features=None, categorical_features=None):
    numeric_features = list(numeric_features or NUMERIC_FEATURES)
    categorical_features = list(categorical_features or CATEGORICAL_FEATURES)
    imputed = [f"{name}__imputed" for name in numeric_features]
    indexers = [
        StringIndexer(inputCol=name, outputCol=f"{name}__index", handleInvalid="keep")
        for name in categorical_features
    ]
    indexed = [f"{name}__index" for name in categorical_features]
    one_hot = OneHotEncoder(
        inputCols=indexed,
        outputCols=[f"{name}__onehot" for name in categorical_features],
        handleInvalid="keep",
        dropLast=False,
    )
    assembler = VectorAssembler(
        inputCols=imputed + [f"{name}__onehot" for name in categorical_features],
        outputCol="unscaledFeatures",
        handleInvalid="keep",
    )
    scaler = StandardScaler(
        inputCol="unscaledFeatures", outputCol="features", withMean=False, withStd=True
    )
    imputer = Imputer(strategy="median", inputCols=numeric_features, outputCols=imputed)
    return Pipeline(stages=[imputer, *indexers, one_hot, assembler, scaler, classifier])


positive_probability = F.udf(lambda vector: float(vector[1]), T.DoubleType())


def main() -> int:
    spark = SparkSession.builder.appName("fraud-model-v2-train").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    joined = load_joined(spark)
    ranges = chronological_ranges(joined)
    train = select_range(joined, ranges["train"]).cache()
    validation = select_range(joined, ranges["validation"]).cache()

    counts = {int(row["label"]): int(row["count"]) for row in train.groupBy("label").count().collect()}
    total = sum(counts.values())
    weights = {label: total / (2.0 * count) for label, count in counts.items()}
    train = train.withColumn(
        "classWeight",
        F.when(F.col("label") == 1.0, F.lit(weights[1])).otherwise(F.lit(weights[0])),
    )
    print(f"Active v2 feature count: {len(FEATURES)} (19 numeric + 6 categorical; is_merchant_cat_mismatch removed, categorie kept)")
    print(f"Chronological ranges: {ranges}")
    print(f"Training class counts: {counts}; inverse-frequency weights: {weights}")
    print(f"Training rows={train.count():,}; validation rows={validation.count():,}")
    evaluator = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )
    candidates = []
    for reg_param, elastic_net in itertools.product((0.01, 0.1), (0.0, 0.5)):
        candidates.append(
            (
                "LogisticRegression",
                {"regParam": reg_param, "elasticNetParam": elastic_net, "maxIter": 100},
                LogisticRegression(
                    labelCol="label",
                    featuresCol="features",
                    weightCol="classWeight",
                    regParam=reg_param,
                    elasticNetParam=elastic_net,
                    maxIter=100,
                ),
            )
        )
    for trees, depth in itertools.product((30, 60), (5, 8)):
        candidates.append(
            (
                "RandomForest",
                {"numTrees": trees, "maxDepth": depth},
                RandomForestClassifier(
                    labelCol="label",
                    featuresCol="features",
                    weightCol="classWeight",
                    numTrees=trees,
                    maxDepth=depth,
                    maxBins=64,
                    seed=20261217,
                ),
            )
        )

    best = None
    best_by_family = {}
    for name, params, classifier in candidates:
        pipeline_model = make_pipeline(classifier).fit(train)
        scored = pipeline_model.transform(validation)
        auc_pr = evaluator.evaluate(scored)
        print(f"Validation candidate: model={name}, params={params}, AUC-PR={auc_pr:.6f}")
        candidate = {"name": name, "params": params, "auc_pr": auc_pr, "model": pipeline_model}
        if best is None or auc_pr > best["auc_pr"]:
            best = candidate
        if name not in best_by_family or auc_pr > best_by_family[name]["auc_pr"]:
            best_by_family[name] = candidate
        del pipeline_model, scored

    if best is None:
        raise RuntimeError("No model candidates were trained")
    print(
        f"Selected by validation AUC-PR: {best['name']} {best['params']} AUC-PR={best['auc_pr']:.6f}"
    )
    best["model"].write().overwrite().save(MODEL_TMP)
    print(f"Candidate pipeline saved to {MODEL_TMP}")
    for family, candidate in best_by_family.items():
        model_path = MODEL_PATHS[family]
        candidate["model"].write().overwrite().save(model_path)
        val_scores = candidate["model"].transform(validation).select(
            "id_transaction",
            "event_ts",
            "label",
            "id_client",
            "montant",
            "canal",
            "pays",
            "hour_of_day",
            positive_probability("probability").alias("fraud_probability"),
        )
        validation_path = VALIDATION_PATHS[family]
        val_scores.write.mode("overwrite").parquet(validation_path)
        print(f"Best {family} pipeline saved to {model_path}")
        print(f"{family} validation scores saved to {validation_path}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
