#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

# Creates the pre-split `profils` table (see docs/profils_schema.md).
# --recreate drops an existing table first; without it an existing table is left untouched.
SHELL_BIN=/opt/hbase/bin/hbase

exists=$(echo "exists 'profils'" | docker exec -i fraud-hbase "$SHELL_BIN" shell -n 2>&1 | grep -c "does exist" || true)

if [ "${1:-}" = "--recreate" ] && [ "$exists" != "0" ]; then
  printf "disable 'profils'\ndrop 'profils'\n" | docker exec -i fraud-hbase "$SHELL_BIN" shell -n
  exists=0
fi

if [ "$exists" = "0" ]; then
  echo "create 'profils', {NAME => 'ref', VERSIONS => 1}, {NAME => 'stats', VERSIONS => 1}, SPLITS => ['C001000', 'C002000', 'C003000', 'C004000']" \
    | docker exec -i fraud-hbase "$SHELL_BIN" shell -n
else
  echo "[init_profils] 'profils' already exists, left unchanged (use --recreate to rebuild)."
fi

printf "describe 'profils'\nlist_regions 'profils'\n" | docker exec -i fraud-hbase "$SHELL_BIN" shell -n 2>&1 | grep -E "NAME|C00|Took|ENABLED" | head -20
