#!/usr/bin/env bash
# Supervisor for streaming/fraud_scorer.py inside fraud-spark.
# Restarts the job when it exits non-zero: at most MAX_RESTARTS in WINDOW_S seconds, BACKOFF_S between tries.
# Usage: scripts/run_scorer.sh [extra fraud_scorer.py args]      (stop: kill $(cat data/eval/logs/supervisor.pid))
export MSYS_NO_PATHCONV=1
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MAX_RESTARTS="${MAX_RESTARTS:-5}"; WINDOW_S="${WINDOW_S:-600}"; BACKOFF_S="${BACKOFF_S:-3}"
SUP_LOG="$ROOT/data/eval/logs/supervisor.log"; JOB_LOG=/workspace/data/eval/logs/scorer.log
mkdir -p "$ROOT/data/eval/logs"
echo $$ > "$ROOT/data/eval/logs/supervisor.pid"

log() { echo "$(date '+%F %T') [supervisor] $*" | tee -a "$SUP_LOG"; }
reason() {
  case "$1" in
    137) echo "killed by SIGKILL (exit 137)";;
    143) echo "terminated by SIGTERM (exit 143)";;
    130) echo "interrupted (exit 130)";;
    *)   echo "exit code $1";;
  esac
}
stop_job() { docker exec fraud-spark pkill -f fraud_scorer.py >/dev/null 2>&1 || true; }
trap 'log "supervisor stopped by signal; stopping job"; stop_job; exit 0' TERM INT

restarts=()   # epoch seconds of recent restarts
starts=0
while true; do
  docker exec fraud-spark pkill -9 -f fraud_scorer.py >/dev/null 2>&1 || true   # leftovers of a killed run
  starts=$((starts + 1))
  log "start #$starts"
  docker exec fraud-spark bash -c "spark-submit --master 'local[2]' /workspace/streaming/fraud_scorer.py --starting-offsets @/workspace/data/eval/scorer_start_offsets.json $* >> $JOB_LOG 2>&1" &
  child=$!
  wait "$child"; code=$?
  if [ "$code" -eq 0 ]; then log "job exited cleanly (exit 0); not restarting"; exit 0; fi
  now=$(date +%s); kept=()
  for t in "${restarts[@]}"; do [ $((now - t)) -lt "$WINDOW_S" ] && kept+=("$t"); done
  restarts=("${kept[@]}")
  if [ "${#restarts[@]}" -ge "$MAX_RESTARTS" ]; then
    log "job died: $(reason "$code"); $MAX_RESTARTS restarts already used in the last ${WINDOW_S}s -> giving up"; exit 1
  fi
  restarts+=("$now")
  log "job died: $(reason "$code"); restart ${#restarts[@]}/$MAX_RESTARTS in window, waiting ${BACKOFF_S}s"
  sleep "$BACKOFF_S"
done
