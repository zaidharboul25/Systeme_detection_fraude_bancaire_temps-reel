#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

# Puts the scoring pipeline back to a known state:
#   1. deletes the scorer checkpoint and the scorer-only outputs on HDFS (to Trash semantics of HDFS: no -skipTrash)
#   2. truncates the HBase tables alertes, alertes_live and profils (regions/splits are kept)
#   3. records the current Kafka end offsets in data/eval/scorer_start_offsets.json, so the scorer
#      (started with --starting-offsets @data/eval/scorer_start_offsets.json) ignores older replays
#      without deleting any topic data
#   4. rebuilds profils from silver history up to the cutoff (default 2026-06-03)
# Usage: bash hbase/reset_state.sh [--cutoff YYYY-MM-DD]

CUTOFF="2026-06-03"
if [ "${1:-}" = "--cutoff" ]; then CUTOFF="${2:?--cutoff needs a date}"; fi
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HBASE_SHELL=/opt/hbase/bin/hbase
SCORER_PATHS=(/checkpoints/scorer /datalake/gold/scored_transactions /datalake/bronze/quarantine)

echo "[reset] HDFS: scorer checkpoint + scorer outputs"
for path in "${SCORER_PATHS[@]}"; do
  docker exec fraud-namenode hdfs dfs -rm -r -f "$path" >/dev/null
  docker exec fraud-namenode hdfs dfs -mkdir -p "$path"
done
docker exec fraud-namenode hdfs dfs -chmod -R 777 /checkpoints/scorer

for table in alertes alertes_live profils; do
  found=$(echo "exists '$table'" | docker exec -i fraud-hbase "$HBASE_SHELL" shell -n 2>&1 || true)
  if [[ "$found" == *"does exist"* ]]; then
    echo "[reset] HBase: truncate $table"
    echo "truncate_preserve '$table'" | docker exec -i fraud-hbase "$HBASE_SHELL" shell -n >/dev/null
  else
    echo "[reset] HBase: table $table does not exist yet, skipped"
  fi
done

echo "[reset] Kafka end offsets -> data/eval/scorer_start_offsets.json"
cd "$ROOT"
mkdir -p data/eval
python - data/eval/scorer_start_offsets.json <<'PY'
import json, subprocess, sys
out = {}
for topic in ("transactions", "alertes"):
    text = subprocess.run(
        ["docker", "exec", "fraud-kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
         "--bootstrap-server", "kafka:29092", "--topic", topic, "--time", "-1"],
        check=True, capture_output=True, text=True).stdout
    for line in text.split():
        name, part, off = line.split(":")
        out.setdefault(name, {})[part] = int(off)
json.dump(out, open(sys.argv[1], "w"))
print(json.dumps(out))
PY

echo "[reset] bootstrap profils (cutoff $CUTOFF)"
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/hbase/bootstrap_profiles.py --cutoff "$CUTOFF" 2>&1 | grep -E "^(cutoff|HBase)"

echo "[reset] bootstrap XGBoost client state (cutoff $CUTOFF)"
docker exec fraud-spark python3 /workspace/hbase/bootstrap_xgb_state.py --cutoff "$CUTOFF"
