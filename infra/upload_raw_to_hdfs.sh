#!/usr/bin/env bash
set -euo pipefail

# Streams reference tables (clients.csv, commercants.csv) and volume dataset (paysim.csv)
# directly into HDFS /datalake/raw/... without loading files into memory, then prints HDFS sizes.

if ! docker ps --format '{{.Names}}' | grep -qx 'fraud-namenode'; then
  echo "[ERROR] Container 'fraud-namenode' is not running. Start profile 'core' first:" >&2
  echo "        bash infra/start.sh core" >&2
  exit 1
fi

echo "[upload_raw] Ensuring HDFS /datalake/raw directories exist..."
MSYS_NO_PATHCONV=1 docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -mkdir -p \
  /datalake/raw/clients \
  /datalake/raw/commercants \
  /datalake/raw/paysim \
  /datalake/raw/transactions \
  /datalake/raw/sale

upload_file() {
  local src_rel="$1"
  local dst_hdfs="$2"
  echo "[upload_raw] Streaming ${src_rel} -> hdfs://namenode:9000${dst_hdfs} ..."
  MSYS_NO_PATHCONV=1 docker exec fraud-namenode \
    /opt/hadoop/bin/hdfs dfs -put -f "/workspace/${src_rel}" "${dst_hdfs}"
}

upload_file "data/raw/clients.csv" "/datalake/raw/clients/clients.csv"
upload_file "data/raw/commercants.csv" "/datalake/raw/commercants/commercants.csv"
# paysim.csv (470 MB) is for volume tests only; no job reads it.
if [ -f "$(dirname "${BASH_SOURCE[0]}")/../data/raw/paysim.csv" ]; then
  upload_file "data/raw/paysim.csv" "/datalake/raw/paysim/paysim.csv"
else
  echo "[upload_raw] data/raw/paysim.csv not found -> skipped (volume tests only)."
fi

# Optional flag --all to also stage clean CSV and noisy JSONL on HDFS for Pig/MR batch comparisons
if [ "${1:-}" = "--all" ]; then
  upload_file "data/raw/transactions_50000.csv" "/datalake/raw/transactions/transactions_50000.csv"
  upload_file "data/raw/transactions_sale.jsonl" "/datalake/raw/sale/transactions_sale.jsonl"
fi

echo ""
echo "[upload_raw] HDFS sizes under /datalake/raw (hdfs dfs -du -h):"
MSYS_NO_PATHCONV=1 docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -du -h /datalake/raw/*

echo ""
echo "[upload_raw] HDFS file listing:"
MSYS_NO_PATHCONV=1 docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -ls -h /datalake/raw/clients /datalake/raw/commercants /datalake/raw/paysim
