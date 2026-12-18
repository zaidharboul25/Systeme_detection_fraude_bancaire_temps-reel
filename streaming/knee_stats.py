"""t1-t0 of all scored rows (Parquet) and of the alerts (HBase) after one replay; prints one JSON line."""

import json
import os
import sys

import numpy as np

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession

from alert_codec import decode_alert
from fraud_scorer import SCORED_PATH
from profile_io import connect

spark = SparkSession.builder.appName("knee-stats").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
rows = spark.read.parquet(SCORED_PATH).select("kafka_ts_ms", "scored_at_ms").collect()
scored = np.array([r["scored_at_ms"] - r["kafka_ts_ms"] for r in rows], dtype=float)
alerts = np.array([decode_alert(c)["latency_ms"] for _, c in connect().table("alertes").scan(columns=[b"tx", b"score"])], dtype=float)


def pack(v):
    return {"n": len(v), "median": round(float(np.median(v))), "p95": round(float(np.percentile(v, 95))), "p99": round(float(np.percentile(v, 99))), "max": round(float(v.max()))}


print("KNEE " + json.dumps({"scored": pack(scored), "alerts": pack(alerts)}))
spark.stop()
