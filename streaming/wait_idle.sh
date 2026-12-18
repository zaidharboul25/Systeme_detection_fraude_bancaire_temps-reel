#!/usr/bin/env bash
# Wait until the scorer log shows no new batch line for N consecutive polls (default 5 x 3 s). Usage: wait_idle.sh [min_rows]
cd "$(dirname "${BASH_SOURCE[0]}")/.."
last=-1; stable=0
for i in $(seq 1 200); do
  sleep 3
  n=$(grep -c '^{"batch"' data/eval/logs/scorer.log || true)
  if [ "$n" = "$last" ] && [ "$n" -gt 0 ]; then stable=$((stable + 1)); else stable=0; fi
  last=$n
  [ "$stable" -ge "${1:-5}" ] && break
done
python streaming/log_summary.py
