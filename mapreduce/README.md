# `mapreduce/` — Java MapReduce Daily Aggregations (Containerized Maven Build)

Compiles `DailySilverStatsJob.java` inside `maven:3.9-eclipse-temurin-17` (`--release 11`, zero host Java/Maven install) and runs on YARN over `/datalake/silver/transactions` (`setInputDirRecursive(true)`) to compute exact daily `(tx_count, total_amount)` without fraud labels, writing `/datalake/gold/mr_daily_stats`.

## Commands

```bash
# Compile JAR in Maven container and execute MapReduce job on YARN
bash mapreduce/run_mr.sh

# Reconcile Pig == Java MapReduce == Hive daily counts & amounts
python docs/reconcile_daily_counts.py
```
