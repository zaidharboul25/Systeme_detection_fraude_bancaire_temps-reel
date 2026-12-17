# `streaming/` — Spark Structured Streaming (Bronze & Real-Time Scoring)

Spark `3.5.3` Structured Streaming jobs executed inside `fraud-spark` (`local[2]`, pre-bundled with `spark-sql-kafka-0-10_2.12:3.5.3` and `happybase==1.2.0`), connecting to Kafka via `INTERNAL` listener `kafka:29092`, HDFS via `hdfs://namenode:9000`, and HBase Thrift via `hbase:9090`:

1. `bronze_writer.py`: consumes Kafka `transactions` -> raw Parquet in `/datalake/bronze/transactions` partitioned by `dt`, checkpoint `/checkpoints/bronze`.
2. `fraud_scorer.py`: parses & validates JSON, deduplicates with `dropDuplicatesWithinWatermark`, enriches with client/merchant profiles, scores with `/models/fraud_model`, writes alerts to Kafka `alertes` + HBase `alertes`, updates HBase `profils` and `/datalake/gold`.

## Commands

```bash
# Run infra smoke test (Kafka INTERNAL -> HDFS Parquet -> HBase Thrift)
docker exec fraud-spark spark-submit --master local[2] /workspace/streaming/_smoke_kafka_hdfs_hbase.py

# Start Bronze ingestion stream
docker exec fraud-spark spark-submit --master local[2] /workspace/streaming/bronze_writer.py

# Start Real-Time Fraud Scoring stream
docker exec fraud-spark spark-submit --master local[2] /workspace/streaming/fraud_scorer.py
```
