#!/usr/bin/env bash
set -euo pipefail

BURST_THRESHOLD="${1:-2}"

echo "[pig_silver] Cleaning target HDFS directories under /datalake/silver and /datalake/gold/pig_daily_stats..."
MSYS_NO_PATHCONV=1 docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -rm -r -f \
  /datalake/silver/transactions \
  /datalake/silver/rejects \
  /datalake/silver/audit_counts \
  /datalake/gold/pig_daily_stats >/dev/null

echo "[pig_silver] Running pig/clean_transactions.pig on YARN MapReduce (-x mapreduce, BURST_THRESHOLD=${BURST_THRESHOLD})..."
MSYS_NO_PATHCONV=1 docker exec fraud-pig pig -x mapreduce \
  -p "BURST_THRESHOLD=${BURST_THRESHOLD}" \
  /workspace/pig/clean_transactions.pig

echo ""
echo "========================================================================"
echo "PIG SILVER RECONCILIATION REPORT"
echo "========================================================================"
AUDIT_TEXT="$(MSYS_NO_PATHCONV=1 docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -cat '/datalake/silver/audit_counts/part-*')"
echo "${AUDIT_TEXT}"

INPUT_N=$(echo "${AUDIT_TEXT}" | awk -F'\t' '$1=="01_input_total"{print $2}')
VALID_N=$(echo "${AUDIT_TEXT}" | awk -F'\t' '$1=="02_valid_silver"{print $2}')
REJECTS_N=$(echo "${AUDIT_TEXT}" | awk -F'\t' '$1=="03_rejects_total"{print $2}')
DUPS_N=$(echo "${AUDIT_TEXT}" | awk -F'\t' '$1=="04_duplicates_removed"{print $2}')
RHS_SUM=$((VALID_N + REJECTS_N + DUPS_N))

echo "------------------------------------------------------------------------"
echo "Conservation Check: input (${INPUT_N}) == valid (${VALID_N}) + rejects (${REJECTS_N}) + duplicates (${DUPS_N}) = ${RHS_SUM}"
if [ "${INPUT_N}" -ne "${RHS_SUM}" ]; then
  echo "[ERROR] RECONCILIATION FAILED: ${INPUT_N} != ${RHS_SUM}" >&2
  exit 1
fi
echo "[OK] RECONCILIATION HOLDS EXACTLY (${INPUT_N} == ${RHS_SUM})"
echo "========================================================================"
