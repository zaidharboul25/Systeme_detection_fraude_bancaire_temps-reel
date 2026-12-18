"""Build HBase `profils` from silver history up to a cutoff day (default 2026-06-03 = train + validation)."""

from __future__ import annotations

import argparse
import os
import sys
from collections import OrderedDict

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "streaming"))

from pyspark.sql import SparkSession

from feature_engine import compute_client_features, empty_state, load_feature_names
from profile_io import TABLE, connect, put_states, read_clients, read_silver

METADATA_PATH = "hdfs://namenode:9000/models/v2/metadata.json"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--cutoff", default="2026-06-03", help="last history day included (YYYY-MM-DD)")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("profils-bootstrap").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    feature_names = load_feature_names("\n".join(r["value"] for r in spark.read.text(METADATA_PATH).collect()))
    clients = read_clients(spark)
    history = read_silver(spark, last_day=args.cutoff)
    spark.stop()

    by_client = OrderedDict()
    for tx in history:
        by_client.setdefault(tx["id_client"], []).append(tx)
    states = {}
    for client, ref in clients.items():
        _, states[client] = compute_client_features(empty_state(ref), by_client.get(client, []), feature_names)

    unknown = set(by_client) - set(clients)
    if unknown:
        raise RuntimeError(f"{len(unknown)} history clients missing from clients.csv, e.g. {sorted(unknown)[:3]}")

    connection = connect()
    table = connection.table(TABLE)
    put_states(table, states)
    rows = sum(1 for _ in table.scan(columns=[b"ref:age"]))
    with_history = sum(1 for _ in table.scan(columns=[b"stats:tx_count"]))
    print(f"cutoff={args.cutoff} history_rows={len(history)} clients={len(clients)}")
    print(f"HBase {TABLE}: rows={rows} rows_with_stats={with_history} (cold-start clients={rows - with_history})")
    for client in ("C000001", "C003093"):
        row = table.row(client.encode())
        print(client, {k.decode(): (v.hex() if len(v) > 24 else v) for k, v in sorted(row.items())})
        print(client, "decoded:", states[client])
    connection.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
