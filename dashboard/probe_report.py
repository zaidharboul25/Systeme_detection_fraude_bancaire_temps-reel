"""Report injected-fraud visibility latency from the dashboard data and browser probes."""

import csv
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import data  # noqa: E402

EVAL = Path(__file__).resolve().parents[1] / "data" / "eval"
t0 = {r["id_transaction"]: int(r["kafka_ts_ms"])
      for r in csv.DictReader((EVAL / "injected_fraud_ids.csv").open(encoding="utf-8"))}
data_seen = list(csv.DictReader((EVAL / "probe_seen.csv").open(encoding="utf-8")))
browser_seen = list(csv.DictReader((EVAL / "probe_browser.csv").open(encoding="utf-8")))

conn = data.connect()
alerts = {}
for _, cells in conn.table("alertes").scan(columns=[b"tx:id_transaction", b"score:severity", b"score:scored_at_ms"]):
    if b"tx:id_transaction" in cells:
        row = data.decode_alert(cells)
        alerts[row["id_transaction"]] = row


def stats(values):
    if not values:
        return "n=0"
    values = np.asarray(values, dtype=float)
    return (f"n={len(values):3d} median={np.median(values):6.0f} "
            f"p95={np.percentile(values, 95):6.0f} p99={np.percentile(values, 99):6.0f} "
            f"max={np.max(values):6.0f} ms")


print(f"injected frauds={len(t0)} alerted by model={sum(i in alerts for i in t0)}")
scorer = [alerts[i]["scored_at_ms"] - t0[i] for i in t0 if i in alerts]
print("t1 - t0 (HBase put, alerted injected frauds):", stats(scorer))
for view in ("high", "all"):
    data_time = {r["id_transaction"]: int(r["t_visible_ms"]) for r in data_seen if r["view"] == view}
    browser_time = {r["id_transaction"]: int(r["t_visible_ms"]) for r in browser_seen if r["view"] == view}
    data_values = [data_time[i] - t0[i] for i in t0 if i in data_time]
    browser_values = [browser_time[i] - t0[i] for i in t0 if i in browser_time]
    print(f"view={view:4s} data.py: {stats(data_values)} | browser DOM newest: {stats(browser_values)}")
    common = set(data_time) & set(browser_time) & set(t0)
    print(f"  browser-data same-id delta: {stats([browser_time[i] - data_time[i] for i in common])}")

high_values = [int(r["t_visible_ms"]) - t0[r["id_transaction"]]
               for r in browser_seen if r["view"] == "high" and r["id_transaction"] in t0]
p95 = np.percentile(high_values, 95) if high_values else float("inf")
print("J4 browser display (default high view, p95 < 5000 ms):", "PASS" if p95 < 5000 else "FAIL",
      "| max reported above")
if p95 >= 5000:
    raise SystemExit(2)
