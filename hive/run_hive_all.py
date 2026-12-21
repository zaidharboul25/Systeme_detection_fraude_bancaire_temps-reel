#!/usr/bin/env python3
"""
Executes Hive Step 3.4 & 3.5 end-to-end:
1. Extracts isolated 2-column train_labels.csv (id_transaction,is_fraud) streamed from
   data/raw/transactions_50000.csv and uploads it to HDFS /datalake/raw/labels/train_labels.csv.
2. Runs hive/ddl_tables.hql (silver_transactions, silver_rejects, gold_daily_kpis, train_labels).
3. Runs hive/features_client.hql (strictly AS-OF past behavioural gold_client_features, no labels).
4. Executes all 10 documented analytical queries in hive/queries/01_*.hql .. 10_*.hql and writes
   their verbatim outputs + descriptions into docs/hive_results.md.
"""

from __future__ import annotations

import csv
import subprocess
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
RAW_TX_CSV = ROOT_DIR / "data" / "raw" / "transactions_50000.csv"
EVAL_DIR = ROOT_DIR / "data" / "eval"
QUERIES_DIR = ROOT_DIR / "hive" / "queries"
RESULTS_MD = ROOT_DIR / "docs" / "hive_results.md"


def run_cmd(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        cmd,
        cwd=str(ROOT_DIR),
        text=True,
        encoding="utf-8",
        errors="replace",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if check and proc.returncode != 0:
        print(f"[ERROR] Command failed ({proc.returncode}): {' '.join(cmd)}", file=sys.stderr)
        print(proc.stdout, file=sys.stderr)
        print(proc.stderr, file=sys.stderr)
        sys.exit(proc.returncode)
    return proc


def stage_isolated_train_labels() -> int:
    EVAL_DIR.mkdir(parents=True, exist_ok=True)
    local_labels = EVAL_DIR / "train_labels.csv"
    row_cnt = 0
    with RAW_TX_CSV.open("r", encoding="utf-8") as fin, local_labels.open(
        "w", newline="", encoding="utf-8"
    ) as fout:
        reader = csv.DictReader(fin)
        writer = csv.writer(fout)
        writer.writerow(["id_transaction", "is_fraud"])
        for row in reader:
            writer.writerow([row["id_transaction"].strip(), int(row["is_fraud"].strip())])
            row_cnt += 1

    run_cmd(
        [
            "docker",
            "exec",
            "fraud-namenode",
            "/opt/hadoop/bin/hdfs",
            "dfs",
            "-mkdir",
            "-p",
            "/datalake/raw/labels",
        ]
    )
    run_cmd(
        [
            "docker",
            "exec",
            "fraud-namenode",
            "/opt/hadoop/bin/hdfs",
            "dfs",
            "-put",
            "-f",
            "/workspace/data/eval/train_labels.csv",
            "/datalake/raw/labels/train_labels.csv",
        ]
    )
    print(f"[hive] Staged {row_cnt:,} isolated labels -> hdfs://namenode:9000/datalake/raw/labels/train_labels.csv")
    return row_cnt


def run_beeline_file(container_hql_path: str, table_format: bool = True) -> str:
    cmd = [
        "docker",
        "exec",
        "fraud-hive",
        "/opt/hive/bin/beeline",
        "--silent=true",
        "-u",
        "jdbc:hive2://localhost:10000",
    ]
    if not table_format:
        cmd.append("--outputformat=tsv2")
    cmd.extend(["-f", container_hql_path])
    proc = run_cmd(cmd, check=True)
    return proc.stdout.strip()


def main() -> None:
    stage_isolated_train_labels()

    print("[hive] 1. Running hive/ddl_tables.hql (Silver, Rejects, Gold KPIs, Isolated Labels)...")
    run_beeline_file("/workspace/hive/ddl_tables.hql")

    print("[hive] 2. Running hive/features_client.hql (Leak-free AS-OF Gold client features)...")
    run_beeline_file("/workspace/hive/features_client.hql")

    # hbase_*.hql need the alertes tables and run through hive/run_hbase_queries.py
    query_files = sorted(QUERIES_DIR.glob("[0-9]*.hql"))
    md_lines = [
        "# Hive Analytical Query Results (`Step 3.4` & `3.5`)",
        "",
        "Executed via Beeline (`jdbc:hive2://localhost:10000`) against external partitioned tables in `fraud_dw` (`silver_transactions`, `silver_rejects`, `gold_daily_kpis`, `gold_client_features`).",
        "",
    ]

    for qpath in query_files:
        qname = qpath.name
        print(f"[hive] 3. Executing query {qname} ...")
        raw_sql = qpath.read_text(encoding="utf-8").strip()
        comment_lines = [
            line[2:].strip()
            for line in raw_sql.splitlines()
            if line.strip().startswith("--")
        ]
        out_table = run_beeline_file(f"/workspace/hive/queries/{qname}", table_format=True)

        md_lines.append(f"## `{qname}`")
        md_lines.append("")
        for cl in comment_lines[:2]:
            md_lines.append(f"> {cl}")
        md_lines.append("")
        md_lines.append("```sql")
        md_lines.append(raw_sql)
        md_lines.append("```")
        md_lines.append("")
        md_lines.append("**Result:**")
        md_lines.append("```text")
        md_lines.append(out_table)
        md_lines.append("```")
        md_lines.append("")

    RESULTS_MD.write_text("\n".join(md_lines), encoding="utf-8")
    print(f"[hive] Saved all {len(query_files)} query outputs -> {RESULTS_MD}")


if __name__ == "__main__":
    main()
