"""Rows with t1-t0 above a bound, the batch they belonged to, and the per-batch timeline (scorer log + Parquet)."""

import json
import os
import sys
from collections import Counter

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession

from fraud_scorer import SCORED_PATH

BOUND = float(sys.argv[1]) if len(sys.argv) > 1 else 4000
LOG = "/workspace/data/eval/logs/scorer.log"
batches = {}
for line in open(LOG, encoding="utf-8", errors="replace"):
    if line.startswith('{"batch"') and '"skipped"' not in line:
        b = json.loads(line)
        batches[b["batch"]] = b
spark = SparkSession.builder.appName("tail-diag").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
rows = spark.read.parquet(SCORED_PATH).select("id_transaction", "kafka_ts_ms", "scored_at_ms", "batch_id").collect()
lat = {r["id_transaction"]: (r["scored_at_ms"] - r["kafka_ts_ms"], int(r["batch_id"]), r["kafka_ts_ms"]) for r in rows}
first_end = min(b["end_ms"] for b in batches.values())
t_start = min(r["kafka_ts_ms"] for r in rows)
tail = [(i, v) for i, v in lat.items() if v[0] > BOUND]
print(f"rows={len(rows)} batches={len(batches)} rows>{BOUND:.0f}ms: {len(tail)}")
by_batch = Counter(v[1] for _, v in tail)
print("tail rows per batch (batch: n | batch_ms rows | end offset s from first row | steps)")
for b, n in sorted(by_batch.items()):
    info = batches.get(b)
    if info:
        print(f"  batch {b:4d}: {n:3d} | {info['batch_ms']:5d} ms {info['rows']:4d} rows | t+{(info['end_ms'] - t_start) / 1000:6.1f}s | {info['t_ms']}")
    else:
        print(f"  batch {b:4d}: {n:3d} | (no log line)")
dur = np.array([b["batch_ms"] for b in batches.values()])
print(f"batch_ms: median={np.median(dur):.0f} p95={np.percentile(dur, 95):.0f} max={dur.max()}; batches > 2500 ms: {[ (k, v['batch_ms'], round((v['end_ms'] - t_start) / 1000)) for k, v in sorted(batches.items()) if v['batch_ms'] > 2500]}")
print("first 4 batches:", [(k, v["batch_ms"], v["rows"]) for k, v in sorted(batches.items())[:4]])
spark.stop()
