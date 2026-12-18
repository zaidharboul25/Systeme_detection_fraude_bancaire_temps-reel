"""Replay the test period through feature_engine (state in HBase `profils`) and compare with gold_client_features."""

from __future__ import annotations

import argparse
import os
import random
import sys
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession, types as T

from feature_engine import load_feature_names, process_batch
from profile_io import (
    HDFS,
    TABLE,
    connect,
    load_states,
    put_states,
    read_silver,
    restore_rows,
    snapshot_rows,
)

METADATA_PATH = f"{HDFS}/models/v2/metadata.json"
GOLD_PATH = f"{HDFS}/datalake/gold/features_client"
OUT_PATH = f"{HDFS}/tmp/fraud_stream_features_test"
TOLERANCE = 1e-6


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--first-day", default="2026-06-04")
    parser.add_argument("--last-day", default="2026-06-30")
    parser.add_argument("--seed", type=int, default=20261218)
    parser.add_argument("--min-batch", type=int, default=1)
    parser.add_argument("--max-batch", type=int, default=200)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("profils-parity-check").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    feature_names = load_feature_names("\n".join(r["value"] for r in spark.read.text(METADATA_PATH).collect()))
    txs = read_silver(spark, args.first_day, args.last_day)
    clients = sorted({t["id_client"] for t in txs})

    table = connect().table(TABLE)
    snapshot = snapshot_rows(table, clients)
    rng = random.Random(args.seed)
    stream_rows, batch_sizes, bursts_in_batch, split_clients = [], [], [], 0
    client_batches = {}
    try:
        i = 0
        while i < len(txs):
            batch = txs[i:i + rng.randint(args.min_batch, args.max_batch)]
            i += len(batch)
            batch_sizes.append(len(batch))
            counts = Counter(t["id_client"] for t in batch)
            bursts_in_batch.append(sum(1 for c in counts.values() if c >= 2))
            for client in counts:
                client_batches.setdefault(client, set()).add(len(batch_sizes))
            states = load_states(table, counts)
            rows, new_states = process_batch(states, batch, feature_names)
            put_states(table, new_states)
            stream_rows.extend(rows)
    finally:
        restore_rows(table, snapshot)  # leave profils at the bootstrap state

    gold = {
        r["id_transaction"]: r.asDict()
        for r in spark.read.parquet(GOLD_PATH).filter(f"day >= '{args.first_day}' AND day <= '{args.last_day}'").collect()
    }
    silver_ville = {t["id_transaction"]: t["ville"] for t in txs}

    print(f"micro-batches={len(batch_sizes)} sizes min/avg/max={min(batch_sizes)}/{sum(batch_sizes) / len(batch_sizes):.1f}/{max(batch_sizes)}")
    print(f"(batch, client) groups with >=2 tx in the same batch: {sum(bursts_in_batch)}")
    print(f"clients whose transactions spanned >=2 batches: {sum(1 for b in client_batches.values() if len(b) > 1)}")

    stream_ids = {r.id_transaction for r in stream_rows}
    print(f"streaming rows={len(stream_rows)} gold rows={len(gold)} "
          f"missing_in_gold={len(stream_ids - set(gold))} missing_in_stream={len(set(gold) - stream_ids)}")

    max_diff = {name: 0.0 for name in feature_names}
    cat_mismatch = Counter()
    mismatching_rows, first_mismatches = 0, []
    for row in stream_rows:
        gold_row = gold.get(row.id_transaction)
        if gold_row is None:
            mismatching_rows += 1
            continue
        bad = []
        for name in feature_names:
            mine = row.features[name]
            theirs = silver_ville[row.id_transaction] if name == "ville" else gold_row[name]
            if isinstance(mine, str):
                if mine != theirs:
                    cat_mismatch[name] += 1
                    bad.append((name, mine, theirs))
            else:
                diff = abs(float(mine) - float(theirs))
                max_diff[name] = max(max_diff[name], diff)
                if diff > TOLERANCE:
                    bad.append((name, mine, theirs))
        if bad:
            mismatching_rows += 1
            if len(first_mismatches) < 20:
                first_mismatches.append((row.id_transaction, row.id_client, row.ts, bad))

    print(f"rows compared={len(stream_rows)} features compared={len(feature_names)} "
          f"cells compared={len(stream_rows) * len(feature_names)}")
    print("max absolute difference per feature (categoricals: mismatch count):")
    for name in feature_names:
        if name in cat_mismatch or isinstance(stream_rows[0].features[name], str):
            print(f"  {name:28s} mismatches={cat_mismatch[name]}")
        else:
            print(f"  {name:28s} {max_diff[name]:.3e}")
    print(f"rows with any difference > {TOLERANCE:g}: {mismatching_rows}")
    for tx_id, client, ts, bad in first_mismatches:
        print(f"MISMATCH {tx_id} {client} {ts}: " + "; ".join(f"{n}: stream={a!r} hive={b!r}" for n, a, b in bad))

    fields = [T.StructField("id_transaction", T.StringType())]
    for name in feature_names:
        fields.append(T.StructField(name, T.StringType() if isinstance(stream_rows[0].features[name], str) else T.DoubleType()))
    data = [
        tuple([r.id_transaction] + [r.features[n] if isinstance(r.features[n], str) else float(r.features[n]) for n in feature_names])
        for r in stream_rows
    ]
    spark.createDataFrame(data, T.StructType(fields)).write.mode("overwrite").parquet(OUT_PATH)
    print(f"wrote streaming features to {OUT_PATH}")
    print("PARITY:", "PASS" if mismatching_rows == 0 and len(stream_rows) == len(gold) else "FAIL")
    spark.stop()
    return 0 if mismatching_rows == 0 and len(stream_rows) == len(gold) else 2


if __name__ == "__main__":
    raise SystemExit(main())
