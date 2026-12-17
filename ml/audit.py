"""Audit joined gold features, transaction fields, and isolated labels."""

from __future__ import annotations

import io
import subprocess
import sys
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow.dataset as dataset
import pyarrow.parquet as parquet


ROOT = Path(__file__).resolve().parents[1]
TRANSACTIONS = ROOT / "data" / "raw" / "transactions_50000.csv"
LABELS = ROOT / "data" / "eval" / "train_labels.csv"
HDFS_FEATURES = "/datalake/gold/features_client"
FRAUD_RATE_MIN = 0.005
FRAUD_RATE_MAX = 0.03


def hdfs(*args: str) -> bytes:
    result = subprocess.run(
        ["docker", "exec", "fraud-namenode", "hdfs", "dfs", *args],
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    return result.stdout


def load_gold_features() -> pd.DataFrame:
    with tempfile.TemporaryDirectory(prefix="fraud-audit-") as temp_dir:
        hdfs_copy = f"/tmp/fraud-audit-{Path(temp_dir).name}"
        hdfs("-get", HDFS_FEATURES, hdfs_copy)
        subprocess.run(
            ["docker", "cp", f"fraud-namenode:{hdfs_copy}", temp_dir],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        local_features = Path(temp_dir) / Path(hdfs_copy).name
        table = dataset.dataset(local_features, format="parquet", partitioning="hive").to_table()
        return table.to_pandas()


def print_breakdown(df: pd.DataFrame, label: str, column: str) -> None:
    grouped = (
        df.groupby(column, dropna=False)["is_fraud"]
        .agg(rows="size", frauds="sum", fraud_rate="mean")
        .reset_index()
    )
    print(f"\nFraud rate by {label}:")
    print(grouped.to_string(index=False, formatters={"fraud_rate": "{:.4%}".format}))


def main() -> int:
    for path in (TRANSACTIONS, LABELS):
        if not path.is_file():
            raise FileNotFoundError(path)

    print("Loading gold_client_features from HDFS...")
    gold = load_gold_features()
    transactions = pd.read_csv(TRANSACTIONS, dtype={"id_transaction": "string"})
    labels = pd.read_csv(LABELS, dtype={"id_transaction": "string"})

    joined = gold.merge(
        transactions[
            ["id_transaction", "ts", "canal", "categorie", "pays", "ville", "type_carte", "montant"]
        ],
        on="id_transaction",
        how="inner",
        validate="one_to_one",
        suffixes=("_feature", "_transaction"),
    ).merge(labels, on="id_transaction", how="inner", validate="one_to_one")

    if joined.empty:
        raise RuntimeError("The feature, transaction, and label join returned zero rows")
    fraud_rate = float(joined["is_fraud"].mean())
    print(f"Joined rows: {len(joined):,}")
    print(f"Frauds: {int(joined['is_fraud'].sum()):,}")
    print(f"Fraud rate: {fraud_rate:.4%}")
    print(f"Temporal range (payload ts): {joined['ts_transaction'].min()} .. {joined['ts_transaction'].max()}")

    by_day = pd.to_datetime(joined["ts_transaction"]).dt.strftime("%Y-%m-%d")
    by_week = pd.to_datetime(joined["ts_transaction"]).dt.to_period("W-SUN").astype(str)
    for name, periods in (("day", by_day), ("week", by_week)):
        counts = joined.assign(period=periods).groupby("period")["is_fraud"].agg(rows="size", frauds="sum")
        print(f"\nCounts by {name}:")
        print(counts.to_string())

    for column, label in (("canal", "channel"), ("categorie", "category"), ("pays", "country")):
        print_breakdown(joined, label, f"{column}_transaction")
    joined["hour"] = pd.to_datetime(joined["ts_transaction"]).dt.hour
    print_breakdown(joined, "hour", "hour")

    if not FRAUD_RATE_MIN <= fraud_rate <= FRAUD_RATE_MAX:
        print(
            f"STOP: fraud rate {fraud_rate:.4%} is outside "
            f"[{FRAUD_RATE_MIN:.2%}, {FRAUD_RATE_MAX:.2%}].",
            file=sys.stderr,
        )
        return 2
    print(f"Audit gate passed: fraud rate is within [{FRAUD_RATE_MIN:.2%}, {FRAUD_RATE_MAX:.2%}].")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
