"""Check whether merchant-category mismatch is a target-correlated generator artifact."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from audit import load_gold_features


ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    features = load_gold_features()
    transactions = pd.read_csv(
        ROOT / "data/raw/transactions_50000.csv", dtype={"id_transaction": "string"}
    )
    labels = pd.read_csv(ROOT / "data/eval/train_labels.csv", dtype={"id_transaction": "string"})
    frame = (
        features[["id_transaction", "is_merchant_cat_mismatch"]]
        .merge(
            transactions[["id_transaction", "id_commercant", "categorie"]],
            on="id_transaction",
            how="inner",
            validate="one_to_one",
        )
        .merge(labels, on="id_transaction", how="inner", validate="one_to_one")
    )
    frame["mismatch"] = frame["is_merchant_cat_mismatch"].astype(int)
    frame["is_fraud"] = frame["is_fraud"].astype(int)
    print("Definition: 1 if transaction categorie != merchant categorie_commercant, else 0.")
    print(f"Rows joined: {len(frame):,}")
    crosstab = pd.crosstab(frame["mismatch"], frame["is_fraud"], margins=True)
    crosstab.index.name = "mismatch"
    crosstab.columns = ["legitimate" if col == 0 else "fraud" if col == 1 else "All" for col in crosstab.columns]
    print("\nCrosstab counts (rows=mismatch, columns=label):")
    print(crosstab.to_string())
    for label, name in ((1, "fraud"), (0, "legitimate")):
        group = frame[frame["is_fraud"] == label]
        mismatch_count = int(group["mismatch"].sum())
        print(f"{name}: mismatch=1 {mismatch_count:,}/{len(group):,} ({mismatch_count / len(group):.4%})")
    fraud_rate = frame.groupby("mismatch")["is_fraud"].mean()
    print("Fraud rate by mismatch:")
    for mismatch in (0, 1):
        print(f"  mismatch={mismatch}: {fraud_rate.get(mismatch, 0.0):.4%}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
