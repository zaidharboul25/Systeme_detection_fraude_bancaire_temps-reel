"""Publish the validation-selected RandomForest pipeline and v1 metadata to HDFS."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession


SOURCE_MODEL = "hdfs://namenode:9000/tmp/fraud_v1_random_forest_candidate"
DESTINATION = "hdfs://namenode:9000/models/v1"
METADATA_LOCAL = Path("/workspace/ml/model_v1_metadata.json")


def main() -> int:
    metadata = json.loads(METADATA_LOCAL.read_text(encoding="utf-8"))
    if metadata["pipeline_hdfs_path"] != "/models/v1":
        raise RuntimeError("Metadata path must match the requested /models/v1 location")
    spark = SparkSession.builder.appName("fraud-model-v1-publish").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    conf = spark._jsc.hadoopConfiguration()
    destination = spark._jvm.org.apache.hadoop.fs.Path(DESTINATION)
    fs = destination.getFileSystem(conf)
    if fs.exists(destination):
        raise FileExistsError(f"Refusing to overwrite existing HDFS model path: {DESTINATION}")

    PipelineModel.load(SOURCE_MODEL).write().save(DESTINATION)
    metadata_path = spark._jvm.org.apache.hadoop.fs.Path(f"{DESTINATION}/metadata.json")
    metadata_fs = metadata_path.getFileSystem(conf)
    writer = spark._jvm.java.io.OutputStreamWriter(
        metadata_fs.create(metadata_path, False), spark._jvm.java.nio.charset.StandardCharsets.UTF_8
    )
    writer.write(json.dumps(metadata, indent=2, sort_keys=True) + "\n")
    writer.close()
    print(f"PipelineModel saved to {DESTINATION}")
    print(f"Metadata saved to {DESTINATION}/metadata.json")
    print(f"Metadata source copy: {METADATA_LOCAL}")
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
