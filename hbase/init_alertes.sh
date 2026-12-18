#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

# Creates `alertes` (pre-split like profils) and `alertes_live` (24 h TTL); existing tables are left untouched.
SHELL_BIN=/opt/hbase/bin/hbase

create_if_missing() {
  local table="$1" ddl="$2"
  local found
  found=$(echo "exists '$table'" | docker exec -i fraud-hbase "$SHELL_BIN" shell -n 2>&1 || true)
  if [[ "$found" == *"does exist"* ]]; then
    echo "[init_alertes] '$table' already exists, left unchanged."
  else
    echo "$ddl" | docker exec -i fraud-hbase "$SHELL_BIN" shell -n 2>&1 | grep -E "Created|ERROR"
  fi
}

create_if_missing alertes "create 'alertes', {NAME => 'tx', VERSIONS => 1}, {NAME => 'score', VERSIONS => 1}, SPLITS => ['C001000#', 'C002000#', 'C003000#', 'C004000#']"
create_if_missing alertes_live "create 'alertes_live', {NAME => 'tx', VERSIONS => 1, TTL => 86400}, {NAME => 'score', VERSIONS => 1, TTL => 86400}"

printf "describe 'alertes_live'\nlist_regions 'alertes'\n" | docker exec -i fraud-hbase "$SHELL_BIN" shell -n 2>&1 | grep -E "TTL|C00|alertes," | cut -c1-200
