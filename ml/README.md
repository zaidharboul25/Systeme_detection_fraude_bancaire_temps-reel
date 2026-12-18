# `ml/` — Leak-Free Spark Fraud Model (`v2` Active)

The active model (`/models/v2`) uses the 25 artifact-free features defined in `docs/model_contract.md` and `docs/features.md` (`is_merchant_cat_mismatch` removed, `categorie` kept). Labels are joined only for training/evaluation. Split dates, transformations, and dual operating thresholds (`threshold` and `high_severity_threshold`) are specified in `docs/model_contract.md`.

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

# Publish /models/v2 (demotes /models/v1, deletes /models/v1_noartifact) and verify 100-row smoke scoring
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/save_model.py
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/operating_points.py
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/threshold.py --git-hash "$(git rev-parse HEAD)"
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/ml/score_smoke.py
```

The split check can be run independently with `python ml/split_data.py`. Final metrics and limits are in `docs/model_metrics.md`; exported active metadata is in `ml/model_v2_metadata.json` and HDFS `/models/v2/metadata.json`.
