"""Noise proof for the replay of transactions_sale.jsonl: rejects by reason, no double alert, profile state vs deduplicated clean data."""

from __future__ import annotations

import json
import os
import random
import sys
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from kafka import KafkaConsumer, TopicPartition
from pyspark.sql import SparkSession

from feature_engine import load_feature_names, process_batch
from profile_io import HDFS, TABLE, connect, load_states, read_clients
from tx_validation import validate_message
from fraud_scorer import REJECTS_PATH, SCORED_PATH

SALE = "/workspace/data/raw/transactions_sale.jsonl"
CLEAN = "/workspace/data/raw/transactions_50000.csv"
OFFSETS = "/workspace/data/eval/scorer_start_offsets.json"


def main() -> int:
    spark = SparkSession.builder.appName("noise-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    feature_names = load_feature_names("\n".join(r["value"] for r in spark.read.text(f"{HDFS}/models/v2/metadata.json").collect()))

    # what was sent: valid unique ids in file order, and the duplicate lines
    first_valid, dup_lines, invalid = {}, 0, Counter()
    dup_clients = set()
    with open(SALE, encoding="utf-8", errors="replace") as stream:
        lines = [line.rstrip("\r\n") for line in stream]
    for line in lines:
        tx, reason = validate_message(line)
        if reason:
            invalid[reason] += 1
        elif tx["id_transaction"] in first_valid:
            dup_lines += 1
            dup_clients.add(tx["id_client"])
        else:
            first_valid[tx["id_transaction"]] = tx

    start = json.load(open(OFFSETS))["transactions"]
    consumer = KafkaConsumer(bootstrap_servers=["kafka:29092"])
    parts = [TopicPartition("transactions", int(p)) for p in start]
    produced = sum(consumer.end_offsets(parts)[tp] - start[str(tp.partition)] for tp in parts)

    scored = spark.read.parquet(SCORED_PATH)
    n_scored, n_distinct = scored.count(), scored.select("id_transaction").distinct().count()
    try:
        rejects = {r["rejection_reason"]: r["count"] for r in spark.read.parquet(REJECTS_PATH).groupBy("rejection_reason").count().collect()}
    except Exception:
        rejects = {}
    stream_rejects = sum(rejects.values())
    watermark_drops = produced - n_scored - stream_rejects
    print(f"messages produced since reset={produced}  (file lines={len(lines)})")
    print("expected from the file: valid unique=%d, duplicate lines=%d, invalid_json=%d, bad_field=%d"
          % (len(first_valid), dup_lines, invalid["invalid_json"], invalid["bad_field"]))
    print("REJECTS TABLE (rows, by reason):")
    for reason in ("invalid_json", "bad_field", "unknown_client", "out_of_order", "duplicate"):
        print(f"  {reason:15s} {rejects.get(reason, 0)}")
    print(f"  {'duplicate (dropped by the 10-min watermark layer, derived = produced - scored - rejected)':15s} {watermark_drops}")
    print(f"duplicate rows total (profile layer + watermark layer) = {rejects.get('duplicate', 0) + watermark_drops} (file has {dup_lines})")
    print(f"scored rows={n_scored} distinct id_transaction={n_distinct} expected valid unique={len(first_valid)}")

    table = connect().table("alertes")
    alert_ids = [dict(cells)[b"tx:id_transaction"].decode() for _, cells in table.scan(columns=[b"tx:id_transaction"])]
    topic = KafkaConsumer(bootstrap_servers=["kafka:29092"], auto_offset_reset="earliest", enable_auto_commit=False,
                          consumer_timeout_ms=5000)
    a_start = json.load(open(OFFSETS))["alertes"]
    a_parts = [TopicPartition("alertes", int(p)) for p in a_start]
    topic.assign(a_parts)
    for tp in a_parts:
        topic.seek(tp, a_start[str(tp.partition)])
    msgs = [json.loads(m.value)["id_transaction"] for m in topic]
    print(f"alerts: HBase rows={len(alert_ids)} distinct={len(set(alert_ids))}; Kafka messages={len(msgs)} distinct={len(set(msgs))}; "
          f"ids alerted twice={len(msgs) - len(set(msgs)) + len(alert_ids) - len(set(alert_ids))}")

    # reference state: deduplicated clean rows for the valid sale ids, replayed through the engine from the empty-history profile
    clients = read_clients(spark)
    import csv
    by_client = {}
    with open(CLEAN, encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            if row["id_transaction"] in first_valid:
                row["montant"] = float(row["montant"])
                by_client.setdefault(row["id_client"], []).append(row)
    rng = random.Random(20261218)
    sample = rng.sample(sorted(dup_clients), 200)
    reference = {}
    for client in sample:
        _, new_states = process_batch({client: __import__("feature_engine").empty_state(clients[client])}, by_client.get(client, []), feature_names)
        reference[client] = new_states[client]
    actual = load_states(table=connect().table(TABLE), clients=sample)
    bad = [c for c in sample if actual.get(c) != reference[c]]
    print(f"state check: {len(sample)} clients with duplicate lines (seed 20261218): states equal to the deduplicated-clean replay: {len(sample) - len(bad)}/{len(sample)}")
    for c in bad[:5]:
        print("  DIFF", c, actual.get(c), reference[c])
    ok = (n_scored == n_distinct == len(first_valid) and not bad and len(msgs) == len(set(msgs))
          and rejects.get("duplicate", 0) + watermark_drops == dup_lines
          and rejects.get("invalid_json", 0) == invalid["invalid_json"] and rejects.get("bad_field", 0) == invalid["bad_field"])
    print("NOISE PROOF:", "PASS" if ok else "FAIL")
    spark.stop()
    return 0 if ok else 2


if __name__ == "__main__":
    raise SystemExit(main())
