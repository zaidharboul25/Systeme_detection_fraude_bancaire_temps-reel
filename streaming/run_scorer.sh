#!/usr/bin/env bash
# Start / stop the scoring job inside fraud-spark. Usage: run_scorer.sh start [extra fraud_scorer.py args] | stop | log
export MSYS_NO_PATHCONV=1
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG=/workspace/data/eval/logs/scorer.log
case "${1:-}" in
  start)
    shift
    mkdir -p "$ROOT/data/eval/logs"
    docker exec -d fraud-spark bash -c "spark-submit --master 'local[2]' /workspace/streaming/fraud_scorer.py --starting-offsets @/workspace/data/eval/scorer_start_offsets.json $* >> $LOG 2>&1"
    ;;
  stop) docker exec fraud-spark pkill -f fraud_scorer.py || true ;;
  kill9) docker exec fraud-spark pkill -9 -f fraud_scorer.py || true ;;
  log) docker exec fraud-spark tail -n "${2:-20}" $LOG ;;
  *) echo "usage: $0 start|stop|kill9|log" >&2; exit 1 ;;
esac
