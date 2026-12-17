#!/usr/bin/env python3
"""
3-Way Daily Reconciliation Verifier (Step 3.3 & 3.4):
Compares daily (day, tx_count, total_montant) across ALL days between:
  1. Apache Pig        (/datalake/gold/pig_daily_stats/part-*)
  2. Java MapReduce    (/datalake/gold/mr_daily_stats/part-r-00000)
  3. Apache Hive       (SELECT day, COUNT(*), ROUND(SUM(montant), 2) FROM fraud_dw.silver_transactions)
Exits non-zero if any day count, grand total count, or daily amount differs.
"""

from __future__ import annotations

import subprocess
import sys


def read_hdfs_tsv(glob_path: str) -> dict[str, tuple[int, float]]:
    proc = subprocess.run(
        ["docker", "exec", "fraud-namenode", "/opt/hadoop/bin/hdfs", "dfs", "-cat", glob_path],
        text=True,
        encoding="utf-8",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )
    out: dict[str, tuple[int, float]] = {}
    for line in proc.stdout.splitlines():
        s = line.strip()
        if not s:
            continue
        day, cnt_s, amt_s = s.split("\t")[:3]
        out[day] = (int(cnt_s), round(float(amt_s), 2))
    return out


def read_hive_daily() -> dict[str, tuple[int, float]]:
    proc = subprocess.run(
        [
            "docker",
            "exec",
            "fraud-hive",
            "/opt/hive/bin/beeline",
            "--silent=true",
            "--outputformat=tsv2",
            "--showHeader=false",
            "-u",
            "jdbc:hive2://localhost:10000",
            "-e",
            "SELECT day, COUNT(*), ROUND(SUM(montant), 2) FROM fraud_dw.silver_transactions GROUP BY day ORDER BY day;",
        ],
        text=True,
        encoding="utf-8",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )
    out: dict[str, tuple[int, float]] = {}
    for line in proc.stdout.splitlines():
        s = line.strip()
        if not s or not s[:4].isdigit():
            continue
        parts = s.split("\t")
        if len(parts) >= 3:
            out[parts[0]] = (int(parts[1]), round(float(parts[2]), 2))
    return out


def main() -> None:
    pig = read_hdfs_tsv("/datalake/gold/pig_daily_stats/part-*")
    mr = read_hdfs_tsv("/datalake/gold/mr_daily_stats/part-r-00000")
    hive = read_hive_daily()

    all_days = sorted(set(pig) | set(mr) | set(hive))
    mismatches: list[str] = []

    print("=" * 88)
    print("3-WAY DAILY RECONCILIATION: APACHE PIG vs JAVA MAPREDUCE vs APACHE HIVE")
    print("=" * 88)
    print(f"Distinct days: Pig={len(pig)}, MapReduce={len(mr)}, Hive={len(hive)}")
    print("\nSample first 10 days:")
    print(
        f"{'Day':<12} | {'Pig (cnt / amt)':<22} | {'MapReduce (cnt / amt)':<22} | {'Hive (cnt / amt)':<22}"
    )
    print("-" * 88)

    for idx, day in enumerate(all_days):
        p_val = pig.get(day)
        m_val = mr.get(day)
        h_val = hive.get(day)
        if not (
            p_val is not None
            and m_val is not None
            and h_val is not None
            and p_val[0] == m_val[0] == h_val[0]
            and abs(p_val[1] - m_val[1]) <= 0.01
            and abs(m_val[1] - h_val[1]) <= 0.01
        ):
            mismatches.append(f"{day}: pig={p_val}, mr={m_val}, hive={h_val}")
        if idx < 10 and p_val and m_val and h_val:
            print(
                f"{day:<12} | {p_val[0]:>4} / {p_val[1]:>13,.2f} | "
                f"{m_val[0]:>4} / {m_val[1]:>13,.2f} | {h_val[0]:>4} / {h_val[1]:>13,.2f}"
            )

    pig_tot_cnt = sum(v[0] for v in pig.values())
    mr_tot_cnt = sum(v[0] for v in mr.values())
    hive_tot_cnt = sum(v[0] for v in hive.values())

    pig_tot_amt = round(sum(v[1] for v in pig.values()), 2)
    mr_tot_amt = round(sum(v[1] for v in mr.values()), 2)
    hive_tot_amt = round(sum(v[1] for v in hive.values()), 2)

    print("-" * 88)
    print(
        f"{'GRAND TOTAL':<12} | {pig_tot_cnt:>4} / {pig_tot_amt:>13,.2f} | "
        f"{mr_tot_cnt:>4} / {mr_tot_amt:>13,.2f} | {hive_tot_cnt:>4} / {hive_tot_amt:>13,.2f}"
    )
    print("=" * 88)
    print(f"MISMATCHED_DAYS = {len(mismatches)}")

    if mismatches or not (pig_tot_cnt == mr_tot_cnt == hive_tot_cnt):
        for err in mismatches[:10]:
            print("  MISMATCH:", err, file=sys.stderr)
        sys.exit(1)

    print("THREE_WAY_RECONCILIATION = OK (Pig == Java MapReduce == Hive across all days)")


if __name__ == "__main__":
    main()
