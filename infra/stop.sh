#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COMPOSE_FILE="${SCRIPT_DIR}/docker-compose.yml"

usage() {
  cat <<EOF
Usage: bash infra/stop.sh [profile ...] [--volumes]

Profiles:
  core       Stop HDFS + YARN containers
  stream     Stop Kafka + HBase + Spark containers
  batch      Stop Hive + Pig containers
  all        Stop all profiles (default when no profile is passed)
  --remove   Also remove the containers (default: keep them, stopped, so Docker Desktop lists them)
  --volumes  Remove the containers and the named Docker volumes (wipes HDFS/Kafka/HBase state)

Examples:
  bash infra/stop.sh batch
  bash infra/stop.sh stream
  bash infra/stop.sh
  bash infra/stop.sh all --volumes
EOF
}

PROFILES=()
REMOVE_VOLUMES=0
REMOVE_CONTAINERS=0

for arg in "$@"; do
  case "$arg" in
    core|stream|batch)
      PROFILES+=("$arg")
      ;;
    all)
      PROFILES=(core stream batch)
      ;;
    --volumes|-v)
      REMOVE_VOLUMES=1
      REMOVE_CONTAINERS=1
      ;;
    --remove)
      REMOVE_CONTAINERS=1
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "[ERROR] Unknown argument: '$arg'" >&2
      usage
      exit 1
      ;;
  esac
done

if [ "${#PROFILES[@]}" -eq 0 ]; then
  PROFILES=(core stream batch)
fi

if [ "${#PROFILES[@]}" -eq 3 ] && [ "$REMOVE_CONTAINERS" -eq 1 ]; then
  DOWN_ARGS=(--profile core --profile stream --profile batch down)
  if [ "$REMOVE_VOLUMES" -eq 1 ]; then
    DOWN_ARGS+=(-v)
  fi
  echo "[stop.sh] Stopping all profiles..."
  docker compose -f "${COMPOSE_FILE}" "${DOWN_ARGS[@]}"
else
  PROFILE_FLAGS=()
  for p in "${PROFILES[@]}"; do
    PROFILE_FLAGS+=(--profile "$p")
  done
  echo "[stop.sh] Stopping selected profile(s): ${PROFILES[*]}"
  # stop keeps the containers (start them again from Docker Desktop or start.sh); HBase gets its 90 s grace
  docker compose -f "${COMPOSE_FILE}" "${PROFILE_FLAGS[@]}" stop
  if [ "$REMOVE_CONTAINERS" -eq 1 ]; then
    docker compose -f "${COMPOSE_FILE}" "${PROFILE_FLAGS[@]}" rm -f
  fi
fi

echo "[stop.sh] Remaining running containers:"
docker compose -f "${COMPOSE_FILE}" --profile core --profile stream --profile batch ps
