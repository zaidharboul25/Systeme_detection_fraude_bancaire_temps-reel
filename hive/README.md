# `hive/` — Data Warehouse, Analytical Queries & Leak-Free AS-OF Gold Features

External tables in database `fraud_dw` over `/datalake/silver` and `/datalake/gold` partitioned by `day` (derived from payload `ts`):
- `silver_transactions` (`PARTITIONED BY (day STRING)`)
- `silver_rejects` (`/datalake/silver/rejects`)
- `gold_daily_kpis` (`PARTITIONED BY (day STRING)`)
- `gold_client_features` (`PARTITIONED BY (day STRING)` — strictly past AS-OF behavioural aggregates, **no `is_fraud`**)
- `train_labels` (`/datalake/raw/labels/train_labels.csv` — isolated ground-truth labels consumed only by `ml/`)

## Commands

```bash
# Build external warehouse tables, AS-OF Gold features, and execute all 10 queries -> docs/hive_results.md
python hive/run_hive_all.py

# Run a single analytical query interactively via Beeline
docker exec fraud-hive /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -f /workspace/hive/queries/08_reject_reasons_breakdown.hql
```
