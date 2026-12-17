# `pig/` — Batch Silver Cleaning with Apache Pig (`-x mapreduce`)

Reads Bronze Parquet natively on YARN via `org.apache.parquet.pig.ParquetLoader` (`parquet-pig-bundle-1.10.1.jar`), extracts JSON fields with `REGEX_EXTRACT`, classifies rejects (`truncated`, `missing_field`, `bad_ts`, `bad_amount`), deduplicates by `id_transaction`, enriches via replicated joins with `clients.csv` and `commercants.csv`, flags per-minute client bursts (`tx_in_minute > BURST_THRESHOLD`), and writes Hive-partitioned Silver directories (`/datalake/silver/transactions/day=YYYY-MM-DD`) plus `/datalake/silver/rejects`.

## Commands

```bash
# Tiny YARN MapReduce proof (Step 3.1)
docker exec fraud-pig pig -x mapreduce /workspace/pig/smoke_yarn.pig

# Run full Silver cleaning + exact reconciliation check (input = valid + rejects + duplicates)
bash pig/run_pig_silver.sh 2
```
