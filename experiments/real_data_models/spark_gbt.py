"""Spark MLlib GBTClassifier, run inside fraud-spark; writes validation/test scores for compare.py.

docker exec fraud-spark spark-submit --master 'local[2]' --driver-memory 1400m /workspace/experiments/real_data_models/spark_gbt.py
"""

import json
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType

HERE = "/workspace/experiments/real_data_models"
FEATURES = json.load(open(f"{HERE}/data/features.json"))

spark = SparkSession.builder.appName("real-data-gbt").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
df = spark.read.parquet(f"file://{HERE}/data/features.parquet").fillna(-1.0, subset=FEATURES)
train = df.where("split = 'train'").cache()
model = Pipeline(stages=[
    VectorAssembler(inputCols=FEATURES, outputCol="features"),
    GBTClassifier(labelCol="label", maxIter=100, maxDepth=5, stepSize=0.1, seed=7),
])
t0 = time.perf_counter()
fitted = model.fit(train)
train_s = time.perf_counter() - t0
# UDF: the image has no pandas for vector_to_array; file:// because the image defaults to hdfs://namenode
p1 = F.udf(lambda v: float(v[1]), DoubleType())
(fitted.transform(df.where("split != 'train'"))
 .select("trans_num", "split", "label", p1("probability").alias("p"))
 .coalesce(1).write.mode("overwrite").parquet(f"file://{HERE}/data/scores_spark_gbt.parquet"))
json.dump({"train_seconds": train_s, "train_rows": train.count()}, open(f"{HERE}/data/spark_gbt_time.json", "w"))
print(f"spark GBT trained in {train_s:.1f}s")
