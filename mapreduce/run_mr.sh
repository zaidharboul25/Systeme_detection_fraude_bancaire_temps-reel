#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HOST_MR_DIR="$(cd "${SCRIPT_DIR}" && (pwd -W 2>/dev/null || pwd))"

SILVER_IN="${1:-/datalake/silver/transactions}"
MR_OUT="${2:-/datalake/gold/mr_daily_stats}"

if [[ "${SKIP_BUILD:-0}" == "1" && -f "${SCRIPT_DIR}/target/silver-daily-stats-1.0.0.jar" ]]; then
  # the dashboard's Batch jobs page runs from a container, where the host path for docker run -v is unknown
  echo "[run_mr] 1. Using the JAR already built in mapreduce/target (SKIP_BUILD=1)."
else
echo "[run_mr] 1. Building Java MapReduce JAR inside Maven container (no host Java/Maven install)..."
MSYS_NO_PATHCONV=1 docker run --rm \
  -v "${HOST_MR_DIR}:/app" \
  -v "fraud_m2_cache:/root/.m2" \
  -w /app \
  maven:3.9-eclipse-temurin-17 \
  mvn -B -q clean package -DskipTests
fi

echo "[run_mr] 2. Cleaning previous HDFS output ${MR_OUT}..."
MSYS_NO_PATHCONV=1 docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -rm -r -f "${MR_OUT}" >/dev/null

echo "[run_mr] 3. Submitting DailySilverStatsJob on YARN..."
MSYS_NO_PATHCONV=1 docker exec fraud-namenode /opt/hadoop/bin/hadoop jar \
  /workspace/mapreduce/target/silver-daily-stats-1.0.0.jar \
  ma.emsi.fraud.DailySilverStatsJob \
  -Dipc.client.connect.max.retries=0 \
  "${SILVER_IN}" \
  "${MR_OUT}"

echo ""
echo "[run_mr] 4. Sample daily output (first 10 days):"
MSYS_NO_PATHCONV=1 docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -cat "${MR_OUT}/part-r-00000" | head -n 10
