"""Item 5c-2: noise-mode replay vs injected defects (data/eval/noise_injected.csv) and vs the clean-run alerts."""

import csv
import json
import os
import sys
from collections import Counter, defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from kafka import KafkaConsumer, TopicPartition
from pyspark.sql import SparkSession

from fraud_scorer import REJECTS_PATH, SCORED_PATH
from profile_io import connect

EVAL = "/workspace/data/eval"
BASELINE = f"{EVAL}/baseline_alert_ids.txt"
EXPECTED_REASON = {"truncated_json": "invalid_json", "missing_field": "bad_field", "negative_amount": "bad_field",
                   "invalid_ts": "bad_field", "duplicate": "duplicate"}

injected = list(csv.DictReader(open(f"{EVAL}/noise_injected.csv", encoding="utf-8")))
expected = Counter(EXPECTED_REASON[r["defect"]] for r in injected)
dropped_ids = {r["id_transaction"] for r in injected if r["defect"] != "duplicate"}
dup_ids = {r["id_transaction"] for r in injected if r["defect"] == "duplicate"}

spark = SparkSession.builder.appName("noise-proof").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
start = json.load(open(f"{EVAL}/scorer_start_offsets.json"))
consumer = KafkaConsumer(bootstrap_servers=["kafka:29092"])
parts = [TopicPartition("transactions", int(p)) for p in start["transactions"]]
produced = sum(consumer.end_offsets(parts)[tp] - start["transactions"][str(tp.partition)] for tp in parts)
scored = spark.read.parquet(SCORED_PATH)
scored_ids = [r["id_transaction"] for r in scored.select("id_transaction").collect()]
try:
    rejected = {r["rejection_reason"]: r["count"] for r in spark.read.parquet(REJECTS_PATH).groupBy("rejection_reason").count().collect()}
except Exception:
    rejected = {}
watermark_dups = produced - len(scored_ids) - sum(rejected.values())
actual = Counter(rejected)
actual["duplicate"] += watermark_dups
print(f"messages produced={produced}  injected defects={len(injected)} ({dict(Counter(r['defect'] for r in injected))})")
print(f"{'reason':14s} {'injected':>8s} {'observed':>8s}")
ok = True
for reason in ("invalid_json", "bad_field", "duplicate", "unknown_client", "out_of_order"):
    flag = "" if actual.get(reason, 0) == expected.get(reason, 0) else "  <-- MISMATCH"
    ok &= actual.get(reason, 0) == expected.get(reason, 0)
    print(f"{reason:14s} {expected.get(reason, 0):8d} {actual.get(reason, 0):8d}{flag}")
print(f"  (duplicate observed = {rejected.get('duplicate', 0)} profile-layer + {watermark_dups} watermark-layer)")
print(f"scored rows={len(scored_ids)} distinct={len(set(scored_ids))}; defective ids scored: {len(dropped_ids & set(scored_ids))} (must be 0)")

alerts = [dict(c)[b"tx:id_transaction"].decode() for _, c in connect().table("alertes").scan(columns=[b"tx:id_transaction"])]
print(f"alerts in HBase={len(alerts)} distinct={len(set(alerts))} -> ids alerted twice={len(alerts) - len(set(alerts))}")

baseline = set(open(BASELINE).read().split())
# stream order per client, to know which later rows lost history because an earlier row was rejected
rows = [r for r in csv.DictReader(open("/workspace/data/raw/transactions_50000.csv", encoding="utf-8")) if "2026-06-04" <= r["ts"][:10] <= "2026-06-30"]
client_of = {r["id_transaction"]: r["id_client"] for r in rows}
first_drop_ts = {}
for r in rows:
    if r["id_transaction"] in dropped_ids:
        first_drop_ts.setdefault(r["id_client"], (r["ts"], r["id_transaction"]))
affected = {r["id_transaction"] for r in rows if r["id_client"] in first_drop_ts and (r["ts"], r["id_transaction"]) > first_drop_ts[r["id_client"]]}
compare = set(client_of) - dropped_ids
exp_alerts = baseline & compare
got = set(alerts)
only_got, only_exp = got - exp_alerts, exp_alerts - got
unaffected_diff = [i for i in (only_got | only_exp) if i not in affected]
print(f"non-defective rows compared={len(compare)} (of which {len(compare & affected)} follow a dropped row of the same client)")
print(f"clean-run alerts among non-defective rows={len(exp_alerts)}  noisy-run alerts={len(got)}  identical={len(got & exp_alerts)}")
print(f"differences: only in noisy run={len(only_got)}, only in clean run={len(only_exp)}")
print(f"  of which on rows NOT preceded by a dropped row of their client (must be 0): {len(unaffected_diff)}")
print(f"  of which on rows following a dropped row (history legitimately differs): {len(only_got | only_exp) - len(unaffected_diff)}")
ok &= not unaffected_diff and len(alerts) == len(got) and not (dropped_ids & set(scored_ids))
print("NOISE-MODE PROOF:", "PASS" if ok else "FAIL")
spark.stop()
