"""t_visible - t0 for the injected frauds (t0 = Kafka record timestamp from injected_fraud_ids.csv)."""

import csv
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import data  # noqa: E402

EVAL = Path(__file__).resolve().parents[1] / "data" / "eval"
t0 = {r["id_transaction"]: int(r["kafka_ts_ms"]) for r in csv.DictReader((EVAL / "injected_fraud_ids.csv").open(encoding="utf-8"))}
seen = list(csv.DictReader((EVAL / "probe_seen.csv").open(encoding="utf-8")))


def stats(name, values):
    v = np.array(values, dtype=float)
    if not len(v):
        print(f"{name:42s} n=0")
        return None
    print(f"{name:42s} n={len(v):3d} median={np.median(v):6.0f} p95={np.percentile(v, 95):6.0f} p99={np.percentile(v, 99):6.0f} max={v.max():6.0f} ms")
    return np.percentile(v, 95), v.max()


conn = data.connect()
alerts = {i: data.decode_alert(dict(c)) for i, c in
          ((dict(c)[b"tx:id_transaction"].decode(), c) for _, c in conn.table("alertes").scan(columns=[b"tx", b"score"]))}
print(f"injected frauds={len(t0)} alerted by the model={sum(1 for i in t0 if i in alerts)}")
high = {r["id_transaction"]: int(r["t_visible_ms"]) for r in seen if r["view"] == "high"}
allv = {r["id_transaction"]: int(r["t_visible_ms"]) for r in seen if r["view"] == "all"}
stats("t1 - t0 (scorer, injected alerts)", [alerts[i]["scored_at_ms"] - t0[i] for i in t0 if i in alerts])
res_high = stats("t_visible - t0, default view (high)", [high[i] - t0[i] for i in t0 if i in high])
res_all = stats("t_visible - t0, all-severities view", [allv[i] - t0[i] for i in t0 if i in allv])
inj_alert_sev = {i: alerts[i]["severity"] for i in t0 if i in alerts}
print(f"injected alerts by severity: high={sum(1 for s in inj_alert_sev.values() if s == 'high')} alert={sum(1 for s in inj_alert_sev.values() if s == 'alert')};"
      f" never shown in the {'all' if res_all else ''} view: {[i for i in inj_alert_sev if i not in allv]}")
stats("t_visible - t1 (poll wait only), all view", [allv[i] - alerts[i]["scored_at_ms"] for i in t0 if i in allv and i in alerts])
bpath = EVAL / "probe_browser.csv"
if bpath.exists():
    browser = {r["id_transaction"]: int(r["t_visible_ms"]) for r in csv.DictReader(bpath.open(encoding="utf-8"))}
    # browser sees only the newest high alert of each refresh: compare with the probe on the same ids
    common = [i for i in browser if i in high]
    stats("browser DOM - probe (same ids, high view)", [browser[i] - high[i] for i in common])
    inj_b = [i for i in t0 if i in browser]
    stats("browser DOM - t0 (injected seen as newest)", [browser[i] - t0[i] for i in inj_b])
ok = res_high and res_high[0] < 5000
print("J4 display (p95 < 5000 ms, default view):", "PASS" if ok else "FAIL", "| max reported above")
