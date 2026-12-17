# `streaming/` — Spark 3.5.3 Structured Streaming (Bronze & Real-Time Scoring)

Spark `3.5.3` Structured Streaming jobs executed inside `fraud-spark` (`--master local[2]`):

1. `bronze_writer.py`:
   - Reads raw Kafka messages from `kafka:29092` (`transactions`), **with zero JSON parsing or filtering** so corrupted/duplicate lines survive intact for Silver auditing.
   - Schema: `raw_json` (`string`), `kafka_key` (`string`), `kafka_partition` (`int`), `kafka_offset` (`bigint`), `kafka_ts` (`timestamp`, **`t0`**), `ingest_date` (`string`).
   - Writes Parquet partitioned by `ingest_date` to `hdfs://namenode:9000/datalake/bronze/transactions` with checkpoint `hdfs://namenode:9000/checkpoints/bronze` and `.trigger(processingTime='2 seconds')`.
2. `verify_bronze_offsets.py`:
   - Verifies Bronze Parquet schema, row count vs distinct `(kafka_partition, kafka_offset)`, zero missing/duplicated offsets across mid-stream restarts, and surviving corrupt lines.
3. `fraud_scorer.py` *(upcoming step)*:
   - Validates JSON, deduplicates with `dropDuplicatesWithinWatermark`, scores with `/models/fraud_model`, writes alerts to Kafka `alertes` + HBase `alertes`, and records `t1` (`score:scored_at_ms`) right after the HBase `put` commit (`latency_ms = t1 - t0 < 5000 ms`).

## Commands

```bash
# Start Bronze ingestion stream (2-second micro-batches, checkpointed on HDFS)
docker exec fraud-spark spark-submit --master local[2] /workspace/streaming/bronze_writer.py

# Verify Bronze offset continuity & zero duplicates/losses after restart
docker exec fraud-spark spark-submit --master local[2] /workspace/streaming/verify_bronze_offsets.py
```
