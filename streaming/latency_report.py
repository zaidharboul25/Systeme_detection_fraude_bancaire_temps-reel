"""t1 - t0 report for alerts (HBase alertes) and for all scored rows (Parquet) after a replay."""

import csv
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession

from alert_codec import decode_alert
from fraud_scorer import SCORED_PATH
from profile_io import connect


def stats(name, values):
    v = np.array(values, dtype=float)
    print(f"{name:34s} n={len(v):5d} median={np.median(v):7.0f} p95={np.percentile(v, 95):7.0f} "
          f"p99={np.percentile(v, 99):7.0f} max={v.max():7.0f} ms")
    return np.percentile(v, 95), v.max()


alerts = {}
for _, cells in connect().table("alertes").scan(columns=[b"tx", b"score"]):
    row = decode_alert(cells)
    alerts[row["id_transaction"]] = row
injected = {}
with open("/workspace/data/eval/injected_fraud_ids.csv", encoding="utf-8") as stream:
    for r in csv.DictReader(stream):
        injected[r["id_transaction"]] = int(r["kafka_ts_ms"])
inj_alerts = [a for i, a in alerts.items() if i in injected]
print(f"injected frauds sent={len(injected)} alerted={len(inj_alerts)}; "
      f"t0 in HBase == t0 in injected_fraud_ids.csv for {sum(1 for a in inj_alerts if a['kafka_ts_ms'] == injected[a['id_transaction']])}/{len(inj_alerts)}")
p95_i, max_i = stats("injected frauds (alerts) t1-t0", [a["latency_ms"] for a in inj_alerts])
p95_a, max_a = stats("all alerts t1-t0", [a["latency_ms"] for a in alerts.values()])

spark = SparkSession.builder.appName("latency-report").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
rows = spark.read.parquet(SCORED_PATH).select("id_transaction", "kafka_ts_ms", "scored_at_ms").collect()
p95_s, max_s = stats("all scored rows t1-t0", [r["scored_at_ms"] - r["kafka_ts_ms"] for r in rows])
ok = p95_i < 4000 and max_i < 5000 and p95_a < 4000 and max_a < 5000
print("J4 (p95 < 4000 ms and max < 5000 ms on injected and on all alerts):", "PASS" if ok else "FAIL")
spark.stop()
