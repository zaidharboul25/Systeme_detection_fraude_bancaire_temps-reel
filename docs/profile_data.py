#!/usr/bin/env python3
"""
Deterministic data profiler for Step 0.
Reads transactions_50000.csv, clients.csv, commercants.csv, labels_sale.csv,
and streams transactions_sale.jsonl line by line (tolerating broken JSON).
"""

from __future__ import annotations

import csv
import json
import math
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

ROOT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT_DIR / "data" / "raw"

EXPECTED_STREAM_FIELDS = [
    "id_transaction",
    "ts",
    "id_client",
    "id_commercant",
    "categorie",
    "montant",
    "canal",
    "ville",
    "pays",
    "type_carte",
]


def parse_iso_ts(val: Any) -> bool:
    if not isinstance(val, str) or not val.strip():
        return False
    s = val.strip()
    for fmt in (
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S.%f",
    ):
        try:
            datetime.strptime(s, fmt)
            return True
        except ValueError:
            continue
    try:
        datetime.fromisoformat(s.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def print_df_overview(name: str, df: pd.DataFrame, key_col: str | None = None) -> None:
    print(f"\n{'=' * 72}")
    print(f"DATASET: {name}")
    print(f"{'=' * 72}")
    print(f"Row count : {len(df):,}")
    print(f"Columns   : {list(df.columns)}")
    print("\nColumn dtypes & null/empty counts:")
    for col in df.columns:
        null_cnt = int(df[col].isna().sum())
        empty_cnt = 0
        if pd.api.types.is_object_dtype(df[col]) or pd.api.types.is_string_dtype(df[col]):
            empty_cnt = int((df[col].fillna("").astype(str).str.strip() == "").sum()) - null_cnt
        print(
            f"  - {col:<18} dtype={str(df[col].dtype):<10} "
            f"nulls={null_cnt:<6} empty_strings={max(0, empty_cnt)}"
        )

    exact_dups = int(df.duplicated().sum())
    print(f"\nExact duplicate rows: {exact_dups:,}")
    if key_col and key_col in df.columns:
        key_dups = int(df[key_col].duplicated().sum())
        print(f"Duplicate `{key_col}` keys: {key_dups:,}")


def profile_clean_transactions(
    tx_df: pd.DataFrame, clients_df: pd.DataFrame, merchants_df: pd.DataFrame
) -> dict[str, set[str]]:
    print_df_overview("transactions_50000.csv", tx_df, key_col="id_transaction")

    # Timestamp format check
    ts_str = tx_df["ts"].astype(str)
    has_t_sep = int(ts_str.str.contains("T", regex=False).sum())
    has_space_sep = int(ts_str.str.contains(" ", regex=False).sum())
    parsed_ts = pd.to_datetime(tx_df["ts"], errors="coerce")
    bad_ts = int(parsed_ts.isna().sum())
    print(
        f"\nTimestamp check: min={parsed_ts.min()}, max={parsed_ts.max()}, "
        f"unparseable={bad_ts}, ISO-'T'={has_t_sep:,}, space-sep={has_space_sep:,}"
    )

    # Fraud rate
    fraud_counts = tx_df["is_fraud"].value_counts(dropna=False).to_dict()
    total = len(tx_df)
    n_fraud = int((tx_df["is_fraud"] == 1).sum())
    fraud_rate = (n_fraud / total) * 100.0 if total else 0.0
    print(
        f"\nFraud distribution: {fraud_counts} -> "
        f"fraud_count={n_fraud:,}/{total:,} ({fraud_rate:.4f}%)"
    )

    # Amount stats overall & by is_fraud
    print("\nAmount (`montant`) statistics by `is_fraud`:")
    grouped = tx_df.groupby("is_fraud")["montant"]
    stats = grouped.agg(
        count="count",
        mean="mean",
        std="std",
        min="min",
        p25=lambda s: s.quantile(0.25),
        median="median",
        p75=lambda s: s.quantile(0.75),
        p95=lambda s: s.quantile(0.95),
        p99=lambda s: s.quantile(0.99),
        max="max",
    )
    print(stats.to_string(float_format=lambda x: f"{x:,.2f}"))
    non_pos = int((tx_df["montant"] <= 0).sum())
    print(f"Non-positive amounts (<= 0): {non_pos}")

    # Categorical domains
    domains: dict[str, set[str]] = {}
    print("\nCategorical value domains in clean dataset:")
    for col in ["categorie", "canal", "ville", "pays", "type_carte"]:
        vals = sorted(tx_df[col].dropna().astype(str).unique().tolist())
        domains[col] = set(vals)
        print(f"  - {col:<12} ({len(vals)} unique): {vals}")

    # Referential integrity
    client_ids = set(clients_df["id_client"].dropna().astype(str))
    merchant_ids = set(merchants_df["id_commercant"].dropna().astype(str))

    tx_clients = tx_df["id_client"].astype(str)
    tx_merchants = tx_df["id_commercant"].astype(str)
    missing_clients = int((~tx_clients.isin(client_ids)).sum())
    missing_merchants = int((~tx_merchants.isin(merchant_ids)).sum())
    distinct_tx_clients = tx_clients.nunique()
    distinct_tx_merchants = tx_merchants.nunique()

    # Check whether transaction categorie/ville always equal merchant categorie/ville
    tx_m = tx_df.merge(
        merchants_df,
        on="id_commercant",
        how="left",
        suffixes=("_tx", "_merchant"),
    )
    cat_mismatch = int((tx_m["categorie_tx"] != tx_m["categorie_merchant"]).sum())
    ville_diff_merchant = int((tx_m["ville_tx"] != tx_m["ville_merchant"]).sum())

    print("\nReferential Integrity (transactions_50000.csv -> references):")
    print(
        f"  - id_client in clients.csv      : {len(tx_df) - missing_clients:,}/{len(tx_df):,} "
        f"(orphan rows={missing_clients:,}; distinct clients used={distinct_tx_clients:,}/{len(client_ids):,})"
    )
    print(
        f"  - id_commercant in commercants  : {len(tx_df) - missing_merchants:,}/{len(tx_df):,} "
        f"(orphan rows={missing_merchants:,}; distinct merchants used={distinct_tx_merchants:,}/{len(merchant_ids):,})"
    )
    print(
        f"  - tx.categorie != merchant.categorie : {cat_mismatch:,} rows "
        f"| tx.ville != merchant.ville : {ville_diff_merchant:,} rows"
    )

    return domains


def profile_sale_jsonl(
    sale_path: Path,
    labels_path: Path,
    client_ids: set[str],
    merchant_ids: set[str],
    clean_domains: dict[str, set[str]],
) -> None:
    print(f"\n{'=' * 72}")
    print("DATASET: transactions_sale.jsonl + labels_sale.csv (streamed line-by-line)")
    print(f"{'=' * 72}")

    # Stream labels_sale.csv without heavy memory usage
    label_counts = Counter()
    label_ids: set[str] = set()
    dup_label_ids = 0
    total_label_rows = 0
    with labels_path.open("r", encoding="utf-8") as lf:
        reader = csv.DictReader(lf)
        label_cols = reader.fieldnames or []
        for row in reader:
            total_label_rows += 1
            tid = (row.get("id_transaction") or "").strip()
            lbl = (row.get("is_fraud") or "").strip()
            if tid in label_ids:
                dup_label_ids += 1
            label_ids.add(tid)
            label_counts[lbl] += 1

    n_fraud_lbl = label_counts.get("1", 0)
    lbl_fraud_rate = (n_fraud_lbl / total_label_rows * 100.0) if total_label_rows else 0.0
    print(
        f"labels_sale.csv: rows={total_label_rows:,}, cols={label_cols}, "
        f"unique_ids={len(label_ids):,}, duplicate_ids={dup_label_ids:,}, "
        f"distribution={dict(label_counts)} (fraud_rate={lbl_fraud_rate:.4f}%)"
    )

    total_lines = 0
    parsed_json_objects = 0
    valid_clean_lines = 0

    issue_counter: Counter[str] = Counter()
    field_missing_key: Counter[str] = Counter()
    field_null_or_empty: Counter[str] = Counter()
    type_counter: dict[str, Counter[str]] = {f: Counter() for f in EXPECTED_STREAM_FIELDS}
    extra_keys_counter: Counter[str] = Counter()
    ts_sep_counter: Counter[str] = Counter()
    unexpected_domain_vals: dict[str, Counter[str]] = {
        c: Counter() for c in ["categorie", "canal", "ville", "pays", "type_carte"]
    }

    seen_tx_ids: Counter[str] = Counter()
    seen_raw_lines: Counter[str] = Counter()
    valid_seen_tx_ids: set[str] = set()
    valid_duplicate_tx_ids = 0

    examples: dict[str, str] = {}

    with sale_path.open("r", encoding="utf-8", errors="replace") as f:
        for line_no, raw_line in enumerate(f, start=1):
            total_lines += 1
            stripped = raw_line.rstrip("\r\n")
            seen_raw_lines[stripped] += 1

            if not stripped.strip():
                issue_counter["empty_line"] += 1
                examples.setdefault("empty_line", f"line {line_no}: <empty>")
                continue

            try:
                obj = json.loads(stripped)
            except json.JSONDecodeError as exc:
                issue_counter["malformed_or_truncated_json"] += 1
                examples.setdefault(
                    "malformed_or_truncated_json",
                    f"line {line_no}: {stripped[:95]}... ({exc.msg})",
                )
                continue

            if not isinstance(obj, dict):
                issue_counter["json_not_object"] += 1
                examples.setdefault("json_not_object", f"line {line_no}: {stripped[:80]}")
                continue

            parsed_json_objects += 1
            line_issues: list[str] = []

            # Extra / unexpected keys (especially is_fraud leak check)
            extra_keys = set(obj.keys()) - set(EXPECTED_STREAM_FIELDS)
            if extra_keys:
                for k in extra_keys:
                    extra_keys_counter[k] += 1
                line_issues.append("unexpected_extra_fields")
                examples.setdefault(
                    "unexpected_extra_fields", f"line {line_no}: extra={sorted(extra_keys)}"
                )

            # Check presence, nulls, and types for expected fields
            has_missing_key = False
            has_null_or_empty = False
            for field in EXPECTED_STREAM_FIELDS:
                if field not in obj:
                    field_missing_key[field] += 1
                    has_missing_key = True
                else:
                    val = obj[field]
                    type_counter[field][type(val).__name__] += 1
                    if val is None or (isinstance(val, str) and val.strip() == ""):
                        field_null_or_empty[field] += 1
                        has_null_or_empty = True

            if has_missing_key:
                line_issues.append("missing_required_key")
                examples.setdefault("missing_required_key", f"line {line_no}: {stripped[:110]}")
            if has_null_or_empty:
                line_issues.append("null_or_empty_required_value")
                examples.setdefault(
                    "null_or_empty_required_value", f"line {line_no}: {stripped[:110]}"
                )

            # Specific validation on id_transaction & duplicates
            tid = obj.get("id_transaction")
            is_dup_id = False
            if isinstance(tid, str) and tid.strip():
                tid_clean = tid.strip()
                seen_tx_ids[tid_clean] += 1
                if seen_tx_ids[tid_clean] > 1:
                    is_dup_id = True
                    line_issues.append("duplicate_id_transaction")
                    examples.setdefault(
                        "duplicate_id_transaction",
                        f"line {line_no}: id_transaction={tid_clean}",
                    )

            # Timestamp validation
            ts_val = obj.get("ts")
            if ts_val is not None and not (isinstance(ts_val, str) and ts_val.strip() == ""):
                if not parse_iso_ts(ts_val):
                    line_issues.append("invalid_timestamp")
                    examples.setdefault("invalid_timestamp", f"line {line_no}: ts={ts_val!r}")
                else:
                    ts_s = str(ts_val)
                    if "T" in ts_s:
                        ts_sep_counter["ISO_T"] += 1
                    elif " " in ts_s:
                        ts_sep_counter["SPACE"] += 1
                    else:
                        ts_sep_counter["OTHER"] += 1

            # Amount validation
            amt = obj.get("montant")
            if amt is not None and not (isinstance(amt, str) and amt.strip() == ""):
                parsed_amt: float | None = None
                if isinstance(amt, bool):
                    line_issues.append("non_numeric_montant")
                elif isinstance(amt, (int, float)):
                    parsed_amt = float(amt)
                    if math.isnan(parsed_amt) or math.isinf(parsed_amt):
                        line_issues.append("nan_or_inf_montant")
                        parsed_amt = None
                elif isinstance(amt, str):
                    line_issues.append("string_typed_montant")
                    examples.setdefault(
                        "string_typed_montant", f"line {line_no}: montant={amt!r}"
                    )
                    try:
                        parsed_amt = float(amt)
                    except ValueError:
                        line_issues.append("non_numeric_montant")
                        examples.setdefault(
                            "non_numeric_montant", f"line {line_no}: montant={amt!r}"
                        )
                else:
                    line_issues.append("non_numeric_montant")

                if parsed_amt is not None:
                    if parsed_amt < 0:
                        line_issues.append("negative_montant")
                        examples.setdefault(
                            "negative_montant", f"line {line_no}: montant={amt!r}"
                        )
                    elif parsed_amt == 0:
                        line_issues.append("zero_montant")
                        examples.setdefault("zero_montant", f"line {line_no}: montant={amt!r}")
                    elif parsed_amt > 1_000_000:
                        line_issues.append("extreme_outlier_montant_gt_1M")
                        examples.setdefault(
                            "extreme_outlier_montant_gt_1M",
                            f"line {line_no}: montant={amt!r}",
                        )

            # Referential integrity on parsed JSON
            cid = obj.get("id_client")
            if isinstance(cid, str) and cid.strip() and cid.strip() not in client_ids:
                line_issues.append("unknown_id_client")
                examples.setdefault("unknown_id_client", f"line {line_no}: id_client={cid!r}")

            mid = obj.get("id_commercant")
            if isinstance(mid, str) and mid.strip() and mid.strip() not in merchant_ids:
                line_issues.append("unknown_id_commercant")
                examples.setdefault(
                    "unknown_id_commercant", f"line {line_no}: id_commercant={mid!r}"
                )

            # Domain check against clean dataset categories
            for dcol in ["categorie", "canal", "ville", "pays", "type_carte"]:
                v = obj.get(dcol)
                if isinstance(v, str) and v.strip() and v not in clean_domains.get(dcol, set()):
                    unexpected_domain_vals[dcol][v] += 1
                    line_issues.append(f"out_of_domain_{dcol}")
                    examples.setdefault(
                        f"out_of_domain_{dcol}", f"line {line_no}: {dcol}={v!r}"
                    )

            for iss in set(line_issues):
                issue_counter[iss] += 1

            non_dup_issues = [x for x in line_issues if x != "duplicate_id_transaction"]
            if not non_dup_issues:
                if tid_clean in valid_seen_tx_ids:
                    valid_duplicate_tx_ids += 1
                else:
                    valid_seen_tx_ids.add(tid_clean)
                    valid_clean_lines += 1

    exact_raw_line_dups = sum(cnt - 1 for cnt in seen_raw_lines.values() if cnt > 1)
    total_dup_tx_id_occurrences = sum(cnt - 1 for cnt in seen_tx_ids.values() if cnt > 1)
    distinct_tx_ids_duplicated = sum(1 for cnt in seen_tx_ids.values() if cnt > 1)
    invalid_or_dup_lines = total_lines - valid_clean_lines
    matched_labels = len(set(seen_tx_ids.keys()) & label_ids)

    print(f"\nLine summary for `transactions_sale.jsonl`:")
    print(f"  - Total lines read                         : {total_lines:,}")
    print(f"  - Parsed JSON objects                      : {parsed_json_objects:,}")
    print(f"  - Strictly valid & unique lines            : {valid_clean_lines:,}")
    print(f"  - Invalid OR duplicate lines (total)       : {invalid_or_dup_lines:,}")
    print(f"  - Exact duplicate raw lines                : {exact_raw_line_dups:,}")
    print(
        f"  - Duplicate `id_transaction` extra rows    : {total_dup_tx_id_occurrences:,} "
        f"(across {distinct_tx_ids_duplicated:,} distinct transaction IDs; "
        f"{valid_duplicate_tx_ids:,} among otherwise-valid rows)"
    )
    print(f"  - Valid timestamp separator breakdown      : {dict(ts_sep_counter)}")
    print(
        f"  - Parsed `id_transaction` matched in labels_sale.csv : "
        f"{matched_labels:,}/{len(seen_tx_ids):,} unique parsed IDs"
    )
    print(f"  - `is_fraud` present in JSONL?             : {extra_keys_counter.get('is_fraud', 0)} times")

    print("\nBreakdown of anomaly / invalidity / duplicate kinds (a line can have >1 issue):")
    for kind, cnt in issue_counter.most_common():
        ex = examples.get(kind, "")
        print(f"  - {kind:<34}: {cnt:>5,}  | e.g. {ex}")

    print("\nMissing key counts per expected field (among parsed JSON objects):")
    for f_name in EXPECTED_STREAM_FIELDS:
        print(
            f"  - {f_name:<16} missing_key={field_missing_key[f_name]:<5} "
            f"null_or_empty={field_null_or_empty[f_name]:<5} "
            f"json_types={dict(type_counter[f_name])}"
        )

    if extra_keys_counter:
        print(f"\nUnexpected extra JSON keys observed: {dict(extra_keys_counter)}")

    any_domain_anom = any(bool(c) for c in unexpected_domain_vals.values())
    if any_domain_anom:
        print("\nOut-of-domain categorical values observed in sale JSONL:")
        for dcol, cnts in unexpected_domain_vals.items():
            if cnts:
                print(f"  - {dcol:<12}: {dict(cnts)}")


def profile_large_files_headers_only() -> None:
    print(f"\n{'=' * 72}")
    print("LARGE / OPTIONAL FILES + README_dataset.txt CROSS-CHECK (no full memory load)")
    print(f"{'=' * 72}")
    for fname in ["paysim.csv", "creditcard.csv", "README_dataset.txt"]:
        fpath = RAW_DIR / fname
        if not fpath.exists():
            print(f"  - {fname}: NOT FOUND")
            continue
        size_mb = fpath.stat().st_size / (1024 * 1024)
        with fpath.open("r", encoding="utf-8", errors="replace") as fh:
            first_line = fh.readline().strip()
        print(f"  - {fname:<20} size={size_mb:>7.2f} MB | line1={first_line[:110]}")


def main() -> None:
    tx_path = RAW_DIR / "transactions_50000.csv"
    clients_path = RAW_DIR / "clients.csv"
    merchants_path = RAW_DIR / "commercants.csv"
    sale_path = RAW_DIR / "transactions_sale.jsonl"
    labels_path = RAW_DIR / "labels_sale.csv"

    clients_df = pd.read_csv(clients_path)
    merchants_df = pd.read_csv(merchants_path)
    tx_df = pd.read_csv(tx_path)

    print_df_overview("clients.csv", clients_df, key_col="id_client")
    print_df_overview("commercants.csv", merchants_df, key_col="id_commercant")
    clean_domains = profile_clean_transactions(tx_df, clients_df, merchants_df)

    client_ids = set(clients_df["id_client"].dropna().astype(str))
    merchant_ids = set(merchants_df["id_commercant"].dropna().astype(str))
    profile_sale_jsonl(sale_path, labels_path, client_ids, merchant_ids, clean_domains)
    profile_large_files_headers_only()
    print(f"\n{'=' * 72}")
    print("PROFILING COMPLETE")
    print(f"{'=' * 72}")


if __name__ == "__main__":
    main()
