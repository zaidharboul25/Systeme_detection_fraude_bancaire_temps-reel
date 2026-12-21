#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yml"

usage() {
  cat <<EOF
Usage: bash infra/start.sh <profile> [<profile> ...]

Profiles:
  core    HDFS (NameNode + 1 DataNode) + YARN (ResourceManager + NodeManager)
  stream  Kafka 3.7.1 (KRaft) + HBase 2.5.8 (Thrift 9090) + Spark 3.5.3 (local[2])
  batch   Hive 4.0.0 (HiveServer2) + Pig 0.17.0 client (automatically enables 'core' if needed)
  all     Starts core + stream + batch

Examples:
  bash infra/start.sh core stream
  bash infra/start.sh batch
  bash infra/start.sh all
EOF
}

if [ "$#" -eq 0 ]; then
  usage
  exit 1
fi

PROFILE_ARGS=()
NEED_CORE=0

for arg in "$@"; do
  case "$arg" in
    core)
      PROFILE_ARGS+=(--profile core)
      ;;
    stream)
      PROFILE_ARGS+=(--profile stream)
      ;;
    batch)
      NEED_CORE=1
      PROFILE_ARGS+=(--profile batch)
      ;;
    all)
      PROFILE_ARGS=(--profile core --profile stream --profile batch)
      NEED_CORE=0
      break
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "[ERROR] Unknown profile: '$arg'" >&2
      usage
      exit 1
      ;;
  esac
done

if [ "$NEED_CORE" -eq 1 ]; then
  HAS_CORE=0
  for p in "${PROFILE_ARGS[@]}"; do
    if [ "$p" = "core" ]; then HAS_CORE=1; fi
  done
  if [ "$HAS_CORE" -eq 0 ]; then
    echo "[start.sh] Profile 'batch' depends on HDFS/YARN -> enabling 'core' automatically."
    PROFILE_ARGS=(--profile core "${PROFILE_ARGS[@]}")
  fi
fi

# The Hive image copies JARs from fraud-hbase, so that image must exist before Hive is built.
if [[ " ${PROFILE_ARGS[*]} " == *" batch "* ]]; then
  docker compose -f "${COMPOSE_FILE}" --profile stream build hbase
fi

echo "[start.sh] Starting containers with: ${PROFILE_ARGS[*]}"
docker compose -f "${COMPOSE_FILE}" "${PROFILE_ARGS[@]}" up -d --build

echo "[start.sh] Waiting for started containers to report healthy..."
MAX_WAIT=180
ELAPSED=0
while [ "$ELAPSED" -lt "$MAX_WAIT" ]; do
  UNHEALTHY=$(docker compose -f "${COMPOSE_FILE}" "${PROFILE_ARGS[@]}" ps --format json 2>/dev/null \
    | grep -E '"Health":"(starting|unhealthy)"' || true)
  if [ -z "$UNHEALTHY" ]; then
    break
  fi
  sleep 4
  ELAPSED=$((ELAPSED + 4))
done

# Live scorer runs inside fraud-spark; it resumes from its checkpoint, so a restart does not rescore.
if [[ " ${PROFILE_ARGS[*]} " == *" stream "* ]]; then
  if docker exec fraud-spark pgrep -f fraud_scorer.py >/dev/null 2>&1; then
    echo "[start.sh] Live scorer already running."
  else
    echo "[start.sh] Starting the live scorer..."
    bash "${SCRIPT_DIR}/../streaming/run_scorer.sh" start
  fi
  echo "[start.sh] Dashboard: http://localhost:8502   API: http://localhost:8000/docs"
fi

echo ""
echo "[start.sh] Active cluster status:"
docker compose -f "${COMPOSE_FILE}" --profile core --profile stream --profile batch ps
