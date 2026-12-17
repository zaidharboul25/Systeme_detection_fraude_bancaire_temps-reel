"""Create a chronological day split and verify burst groups at both boundaries."""

from __future__ import annotations

from datetime import timedelta

import pandas as pd

from audit import load_gold_features


def main() -> int:
    gold = load_gold_features()
    transactions = pd.read_csv(
        "data/raw/transactions_50000.csv",
        dtype={"id_transaction": "string", "id_client": "string"},
    )
    labels = pd.read_csv("data/eval/train_labels.csv", dtype={"id_transaction": "string"})
    frame = gold.merge(
        transactions[["id_transaction", "id_client", "ts", "canal", "pays"]],
        on="id_transaction",
        how="inner",
        validate="one_to_one",
        suffixes=("_feature", "_transaction"),
    ).merge(labels, on="id_transaction", how="inner", validate="one_to_one")
    frame["event_ts"] = pd.to_datetime(frame["ts_transaction"], errors="raise")
    frame["day"] = frame["event_ts"].dt.strftime("%Y-%m-%d")
    frame["minute"] = frame["event_ts"].dt.floor("min")

    minute_counts = frame.groupby(["id_client_transaction", "minute"])["id_transaction"].transform("size")
    frame["is_burst"] = (minute_counts > 2).astype("int8")
    days = sorted(frame["day"].unique())
    train_end_idx = round(len(days) * 0.70)
    validation_end_idx = train_end_idx + round(len(days) * 0.15)
    train_days = set(days[:train_end_idx])
    validation_days = set(days[train_end_idx:validation_end_idx])
    test_days = set(days[validation_end_idx:])
    frame["split"] = frame["day"].map(
        lambda day: "train" if day in train_days else ("validation" if day in validation_days else "test")
    )

    print(f"Unique payload days: {len(days)}")
    print(
        f"Split day counts: train={len(train_days)} ({min(train_days)}..{max(train_days)}), "
        f"validation={len(validation_days)} ({min(validation_days)}..{max(validation_days)}), "
        f"test={len(test_days)} ({min(test_days)}..{max(test_days)})"
    )
    print("Rows and fraud counts:")
    summary = frame.groupby("split")["is_fraud"].agg(rows="size", frauds="sum")
    for split in ("train", "validation", "test"):
        print(f"  {split}: rows={int(summary.loc[split, 'rows']):,}, frauds={int(summary.loc[split, 'frauds']):,}")

    burst_split_counts = frame.groupby(["id_client_transaction", "minute"])["split"].nunique()
    cross_split_bursts = int((burst_split_counts > 1).sum())
    print(f"Burst groups crossing any split boundary: {cross_split_bursts}")

    boundaries = [pd.Timestamp(days[train_end_idx]), pd.Timestamp(days[validation_end_idx])]
    for name, boundary in zip(("train/validation", "validation/test"), boundaries):
        left = frame[(frame["event_ts"] >= boundary - timedelta(days=1)) & (frame["event_ts"] < boundary)]
        right = frame[(frame["event_ts"] >= boundary) & (frame["event_ts"] < boundary + timedelta(days=1))]
        print(
            f"Boundary {name}: {boundary.isoformat()} | "
            f"frauds in prior 24h={int(left['is_fraud'].sum())} ({len(left):,} rows), "
            f"next 24h={int(right['is_fraud'].sum())} ({len(right):,} rows)"
        )

    if not (train_days and validation_days and test_days) or cross_split_bursts:
        print("STOP: invalid chronological split or a burst group crosses split boundaries.")
        return 2
    print("Split gate passed: chronological partitions are disjoint and no burst group is divided.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
