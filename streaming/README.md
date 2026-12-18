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

4. `feature_engine.py` / `profile_codec.py` / `profile_io.py`: pure sequential feature engine, HBase `profils` codec, Spark/HBase glue (`docs/profils_schema.md`).
5. `parity_check.py` / `score_parity.py`: replay of the test period vs `gold_client_features`, then `/models/v2` score parity.

6. `fraud_scorer.py`: Kafka `transactions` -> validation + dedupe -> `feature_engine` with HBase `profils` -> `/models/v2` (threshold, high-severity threshold and feature list read from `/models/v2/metadata.json`) -> HBase `alertes` / `alertes_live` (`docs/alertes_schema.md`), Kafka `alertes`, Parquet `/datalake/gold/scored_transactions/dt=<payload day>/batch_id=<n>` and rejects in `/datalake/bronze/quarantine/dt=<ingest day>/batch_id=<n>` (`raw_value`, `rejection_reason`, `ingested_at`). Checkpoint `/checkpoints/scorer`.
7. `fast_scoring.py`: reproduces the fitted `/models/v2` preprocessing stages (imputer, indexers, one-hot with `keep`, scaler) in Python and runs only the fitted forest through Spark; probabilities equal `PipelineModel.transform` exactly (max diff 0 on 7,552 rows, `equivalence_check.py`). Replaces the 11-stage `transform`, whose per-batch planning cost ~700 ms.
8. Proof tools: `run_scorer.sh` (start/stop/kill9/log), `equivalence_check.py` (item 4), `noise_check.py` (item 5), `state_checksum.py` (item 6), `latency_report.py` (item 7), `log_summary.py`, `wait_idle.sh`, `ram_sampler.sh`.

## Commands

```bash
# Start Bronze ingestion stream (2-second micro-batches, checkpointed on HDFS)
docker exec fraud-spark spark-submit --master local[2] /workspace/streaming/bronze_writer.py

# Feature parity (restores profils afterwards), then score parity; unit tests run on the host
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/streaming/parity_check.py
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/streaming/score_parity.py
python -m unittest discover -s tests

# Scoring job (reset first; the offsets file makes the job skip older replays without deleting topic data)
bash hbase/reset_state.sh
docker exec -d fraud-spark bash -c "spark-submit --master 'local[2]' /workspace/streaming/fraud_scorer.py --starting-offsets @/workspace/data/eval/scorer_start_offsets.json > /workspace/data/eval/logs/scorer.log 2>&1"

# Verify Bronze offset continuity & zero duplicates/losses after restart
docker exec fraud-spark spark-submit --master local[2] /workspace/streaming/verify_bronze_offsets.py
```
