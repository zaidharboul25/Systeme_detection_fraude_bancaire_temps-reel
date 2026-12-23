"""Spark MLlib RandomForestClassifier on the XGBoost setup: same 24 features, same training days; scores the validation
days (for the threshold) and the same test set. Input and output written by experiments/real_data_models/same_test_set.py.

docker exec fraud-spark spark-submit --master 'local[3]' --driver-memory 1500m /workspace/ml/spark_rf_same_test.py
(run with the live scorer stopped: the container has 2 GB)
"""

import json
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType

DIR = "/workspace/data/eval/spark_rf"
FEATURES = json.load(open(f"{DIR}/features.json"))

spark = SparkSession.builder.appName("spark-rf-same-test-set").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = spark.read.parquet(f"file://{DIR}/features.parquet").fillna(-1.0, subset=FEATURES)  # file://: default FS is HDFS
train = df.where("split = 'train'").cache()
rf = RandomForestClassifier(labelCol="label", numTrees=100, maxDepth=12, featureSubsetStrategy="sqrt",
                            minInstancesPerNode=5, maxBins=64, maxMemoryInMB=512, seed=7)
model = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features"), rf])
t0 = time.perf_counter()
fitted = model.fit(train)
train_s = time.perf_counter() - t0
fitted.stages[1].write().overwrite().save(f"file://{DIR}/model")  # trees, read by the Prediction page export
p1 = F.udf(lambda v: float(v[1]), DoubleType())  # the image has no pandas for vector_to_array
(fitted.transform(df.where("split != 'train'"))
 .select("id_transaction", "split", "label", p1("probability").alias("p"))
 .coalesce(1).write.mode("overwrite").parquet(f"file://{DIR}/scores.parquet"))
json.dump({"train_seconds": round(train_s), "train_rows": train.count(), "spark": spark.version,
           "params": "numTrees 100, maxDepth 12, featureSubsetStrategy sqrt, minInstancesPerNode 5"},
          open(f"{DIR}/train.json", "w"))
print(f"spark RF trained in {train_s:.0f} s")
