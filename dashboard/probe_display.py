"""Display-latency probe: polls data.latest_alerts at the dashboard cadence (1 s) and logs when each alert id is first returned.

Usage: python dashboard/probe_display.py --seconds 200 --out data/eval/probe_seen.csv
Join later with injected_fraud_ids.csv (t0 = Kafka record timestamp) -> t_visible - t0 (dashboard/probe_report.py).
"""

import argparse
import csv
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import data  # noqa: E402

parser = argparse.ArgumentParser()
parser.add_argument("--seconds", type=float, default=200)
parser.add_argument("--period", type=float, default=1.0)
parser.add_argument("--limit", type=int, default=25, help="dashboard default 'Alerts shown'")
parser.add_argument("--out", default="data/eval/probe_seen.csv")
args = parser.parse_args()

conn = data.connect()
seen: dict[tuple[str, str], int] = {}
end = time.time() + args.seconds
tick = time.time()
polls = costs = 0
with open(args.out, "w", newline="", encoding="utf-8") as fh:
    out = csv.writer(fh)
    out.writerow(["id_transaction", "view", "t_visible_ms", "scored_at_ms", "severity"])
    while time.time() < end:
        for view in ("high", "all"):
            t = time.perf_counter()
            rows = data.latest_alerts(conn, args.limit, view)
            now = int(time.time() * 1000)
            costs += time.perf_counter() - t
            polls += 1
            for r in rows:
                key = (r["id_transaction"], view)
                if key not in seen:
                    seen[key] = now
                    out.writerow([r["id_transaction"], view, now, r["scored_at_ms"], r["severity"]])
        fh.flush()
        tick += args.period
        time.sleep(max(0.0, tick - time.time()))
print(f"polls={polls} mean poll cost={costs / polls * 1000:.1f} ms distinct (id,view)={len(seen)}")
