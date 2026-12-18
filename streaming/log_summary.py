"""Summarise the per-batch JSON lines of data/eval/logs/scorer.log."""

import json
import statistics
import sys
from collections import Counter

path = sys.argv[1] if len(sys.argv) > 1 else "data/eval/logs/scorer.log"
rows = scored = alerts = 0
rejects = Counter()
batch_ms, skipped, failed = [], 0, 0
steps = {}
for line in open(path, encoding="utf-8", errors="replace"):
    if "failed:" in line and "[scorer] batch" in line:
        failed += 1
    if not line.startswith('{"batch"'):
        continue
    entry = json.loads(line)
    if "skipped" in entry:
        skipped += 1
        continue
    rows += entry["rows"]; scored += entry["scored"]; alerts += entry["alerts"]
    rejects.update(entry["rejects"]); batch_ms.append(entry["batch_ms"])
    for key, value in entry["t_ms"].items():
        steps.setdefault(key, []).append(value)
print(f"batches={len(batch_ms)} skipped_as_committed={skipped} failed_attempts={failed} rows_seen_by_foreachBatch={rows} scored={scored} alerts={alerts}")
print("rejects:", {k: v for k, v in rejects.items()})
if batch_ms:
    q = statistics.quantiles(batch_ms, n=20) if len(batch_ms) > 1 else [batch_ms[0]] * 19
    print(f"batch_ms median={statistics.median(batch_ms)} p95={q[18]:.0f} max={max(batch_ms)}")
    print("mean ms per step:", {k: round(sum(v) / len(v)) for k, v in steps.items()})
