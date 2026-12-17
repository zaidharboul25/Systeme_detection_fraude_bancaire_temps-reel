# `ml/` — Leak-Free Spark Fraud Model

The model uses only the 25 features in `docs/features.md` plus raw Kafka `ville`. Labels are joined only for training/evaluation. Split dates, transformations, and categorical handling are specified in `docs/model_contract.md`.

## Runtime

Keep `core` running and `batch` plus Kafka/HBase stopped. Model fitting uses the pinned Spark 3.5.3 image as a standalone 2 GiB container on `fraud-net`; this avoids starting the full `stream` profile.

```bash
# Build the pinned Spark image, then start only its standalone container
docker build -t fraud-spark:3.5.3-kafka-hadoop3 -f infra/spark/Dockerfile infra/spark
docker run -d --name fraud-spark --network fraud-net --memory 2g --cpus 2 \
  -v "$PWD/ml:/workspace/ml" -v "$PWD/docs:/workspace/docs" -v "$PWD/data:/workspace/data" \
  fraud-spark:3.5.3-kafka-hadoop3 sleep infinity

# Manual grid search: fit candidates on train and choose by validation AUC-PR
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/train.py

# Calibrate thresholds with validation business cost and recall >= 0.80
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/threshold.py

# Leakage, feature importance, amount baseline, and shuffled-label controls
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/sanity.py

# One final test evaluation, 1,000-resample CIs, and requested segment report
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/evaluate.py

# Publish /models/v1 and verify the 100-row test feature snapshot
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/save_model.py
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/score_smoke.py
```

The split check can be run independently with `python ml/split_data.py`. Final metrics are in `docs/model_metrics.md`; exported metadata is in `ml/model_v1_metadata.json` and HDFS `/models/v1/metadata.json`.
