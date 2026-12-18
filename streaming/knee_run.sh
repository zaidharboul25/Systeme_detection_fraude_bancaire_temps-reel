#!/usr/bin/env bash
# One point of the throughput curve: reset, start the supervised scorer, replay the test period at $1 msg/s, report latency.
# Usage: streaming/knee_run.sh RATE
export MSYS_NO_PATHCONV=1
cd "$(dirname "${BASH_SOURCE[0]}")/.."
RATE="$1"
[ -f data/eval/logs/supervisor.pid ] && kill "$(cat data/eval/logs/supervisor.pid)" 2>/dev/null; sleep 4
: > data/eval/logs/scorer.log; : > data/eval/logs/supervisor.log
bash hbase/reset_state.sh > /dev/null 2>&1
nohup bash scripts/run_scorer.sh > /dev/null 2>&1 &
sleep 55
python generator/replay.py --source clean --from-date 2026-06-04 --to-date 2026-06-30 --rate "$RATE" 2>&1 | grep DONE
bash streaming/wait_idle.sh | sed -n '1p;3p;4p' | cut -c1-260
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/streaming/knee_stats.py 2>&1 | grep KNEE
