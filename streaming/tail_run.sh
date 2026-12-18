#!/usr/bin/env bash
# Reset, start the supervised scorer, replay the test period at $1 msg/s, then print the tail diagnosis. Usage: tail_run.sh RATE
export MSYS_NO_PATHCONV=1
cd "$(dirname "${BASH_SOURCE[0]}")/.."
[ -f data/eval/logs/supervisor.pid ] && kill "$(cat data/eval/logs/supervisor.pid)" 2>/dev/null; sleep 4
: > data/eval/logs/scorer.log; : > data/eval/logs/supervisor.log
bash hbase/reset_state.sh > /dev/null 2>&1
nohup bash scripts/run_scorer.sh > /dev/null 2>&1 &
sleep 55
python generator/replay.py --source clean --from-date 2026-06-04 --to-date 2026-06-30 --rate "$1" 2>&1 | grep DONE
bash streaming/wait_idle.sh > /dev/null
cp data/eval/logs/scorer.log "data/eval/logs/scorer_tail_$1.log"
docker exec fraud-spark spark-submit --master 'local[2]' /workspace/streaming/tail_diag.py 4000 2>&1 | grep -v -E "WARN|INFO"
docker exec fraud-spark python3 /workspace/streaming/state_checksum.py | head -1
