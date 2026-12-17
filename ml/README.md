# `ml/` — Spark MLlib Fraud Model Training & Evaluation

Trains leak-free fraud detection models inside `fraud-spark` (`--master local[2]`) using only features reconstructible at streaming time. Targets `Recall >= 0.80` on `is_fraud = 1` and reports `AUC-PR`, `F1`, Precision, and confusion matrix. Saves pipeline model to HDFS `/models/fraud_model`.

## Commands

```bash
# Train and evaluate model inside fraud-spark, export artifact to HDFS /models/fraud_model
docker exec fraud-spark spark-submit --master local[2] /workspace/ml/train_model.py

# Evaluate saved model on holdout split
docker exec fraud-spark spark-submit --master local[2] /workspace/ml/evaluate_model.py
```
