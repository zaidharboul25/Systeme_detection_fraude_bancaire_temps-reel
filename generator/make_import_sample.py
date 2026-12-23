"""Builds data/samples/import_sample.csv for the dashboard's 'Import a dataset' page: one real week of the Kaggle test
period (5-11 Sep 2026) for every client with a fraud that week plus random other clients, about 3,000 payments,
with the is_fraud label. Same columns as data/raw/transactions_50000.csv.

python generator/make_import_sample.py [--rows 3000] [--seed 7]
"""

from __future__ import annotations

import argparse
import csv
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC, OUT = ROOT / "data" / "raw" / "transactions_50000.csv", ROOT / "data" / "samples" / "import_sample.csv"
WEEK = ("2026-09-05", "2026-09-12")  # frauds in the Kaggle data stop on 11 Sep 2026


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=3000)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    with SRC.open(encoding="utf-8") as f:
        reader = csv.DictReader(f)
        cols = reader.fieldnames
        week = [r for r in reader if WEEK[0] <= r["ts"] < WEEK[1]]
    by_client: dict[str, list] = {}
    for r in week:
        by_client.setdefault(r["id_client"], []).append(r)
    fraud_clients = sorted(c for c, rows in by_client.items() if any(r["is_fraud"] == "1" for r in rows))
    others = sorted(set(by_client) - set(fraud_clients))
    random.Random(a.seed).shuffle(others)
    chosen, n = list(fraud_clients), sum(len(by_client[c]) for c in fraud_clients)
    for c in others:
        if n >= a.rows:
            break
        chosen.append(c)
        n += len(by_client[c])
    rows = sorted((r for c in chosen for r in by_client[c]), key=lambda r: r["ts"])
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)
    frauds = sum(r["is_fraud"] == "1" for r in rows)
    assert rows and frauds, "the week should hold frauds"
    print(f"{OUT}: {len(rows):,} payments, {frauds} frauds, {len(chosen)} clients")


if __name__ == "__main__":
    main()
