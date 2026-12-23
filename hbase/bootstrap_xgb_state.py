"""Seed the XGBoost scorer's per-client state (HBase profils, cell stats:xgb) from the history up to the cutoff day.

Run after bootstrap_profiles.py (the profils rows must exist):
  docker exec fraud-spark python3 /workspace/hbase/bootstrap_xgb_state.py --cutoff 2026-06-03
"""

import argparse
import csv
import json
import sys

sys.path.insert(0, "/workspace/streaming")
import xgb_features as xf  # noqa: E402
from profile_io import TABLE, connect  # noqa: E402

RAW = "/workspace/data/raw"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--cutoff", default="2026-06-03")
    args = ap.parse_args()
    with open(f"{RAW}/clients_xgb.csv", encoding="utf-8") as fh:
        statics = {row["id_client"]: xf.static_from_row(row) for row in csv.DictReader(fh)}
    with open(f"{RAW}/transactions_50000.csv", encoding="utf-8") as fh:
        rows = [r for r in csv.DictReader(fh) if r["ts"][:10] <= args.cutoff]
    rows.sort(key=lambda r: (r["ts"], r["id_transaction"]))
    states = {}
    for r in rows:
        st = statics[r["id_client"]]
        xf.update(states.setdefault(r["id_client"], xf.empty_state()), st, r["ts"], float(r["montant"]), r["categorie"],
                  float(r["merch_lat"]), float(r["merch_long"]))
    table = connect().table(TABLE)
    with table.batch(batch_size=500) as b:
        for client, state in states.items():
            b.put(client.encode(), {b"stats:xgb": json.dumps(state).encode()})
    print(f"xgb state: cutoff={args.cutoff} history_rows={len(rows)} clients={len(states)}")


if __name__ == "__main__":
    main()
