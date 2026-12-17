# `data/raw/` — Raw Datasets (Read-Only Source Files)

Local source files placed here (not tracked in Git):
- `transactions_50000.csv` — 50k clean synthetic transactions with `is_fraud` (training + clean replay).
- `clients.csv` — Client reference table (`id_client`, `ville`, `segment`, `date_inscription`, `age`).
- `commercants.csv` — Merchant reference table (`id_commercant`, `categorie`, `ville`).
- `transactions_sale.jsonl` — 10k noisy JSONL stream records (malformed JSON, missing/null fields, invalid amounts/timestamps, duplicates; no `is_fraud`).
- `labels_sale.csv` — Ground-truth labels (`id_transaction`, `is_fraud`) for `transactions_sale.jsonl`.
- `paysim.csv` — ~6.3M rows (~470 MB) used strictly for HDFS/Pig/Hive/MapReduce volume tests (never for ML due to balance leakage).
- `creditcard.csv` — Optional benchmark dataset (ignored in core pipeline).
- `README_dataset.txt` — Original dataset note.

## Commands

```bash
# Profile core datasets without loading large files into memory
python docs/profile_data.py

# Upload batch/reference files to HDFS (Step 2)
bash infra/upload_raw_to_hdfs.sh
```
