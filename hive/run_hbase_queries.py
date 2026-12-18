#!/usr/bin/env python3
"""Runs hive/queries/hbase_*.hql through beeline and writes docs/hive_on_hbase_results.md,
with the cross-check Hive count == HBase scan count == Kafka `alertes` topic count."""

from __future__ import annotations

import json
import re
import subprocess
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
QUERIES = sorted((ROOT / "hive" / "queries").glob("hbase_*.hql"))
OUT = ROOT / "docs" / "hive_on_hbase_results.md"
BEELINE = ["docker", "exec", "fraud-hive", "/opt/hive/bin/beeline", "-u", "jdbc:hive2://localhost:10000",
           "--silent=true", "--outputformat=tsv2"]


def run(cmd: list[str]) -> str:
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if proc.returncode != 0:
        raise SystemExit(f"FAILED: {' '.join(cmd)}\n{proc.stdout}\n{proc.stderr}")
    return "\n".join(l for l in proc.stdout.splitlines() if not l.startswith(("SLF4J", "WARN")))


def table(tsv: str) -> str:
    rows = [l.split("\t") for l in tsv.strip().splitlines()]
    if not rows:
        return "(no rows)"
    out = ["| " + " | ".join(rows[0]) + " |", "|" + "---|" * len(rows[0])]
    out += ["| " + " | ".join(r) + " |" for r in rows[1:]]
    return "\n".join(out)


def main() -> None:
    parts = [f"# Hive on HBase results (Step 5c, item 4)\n\nGenerated {datetime.now():%Y-%m-%d %H:%M} by `python hive/run_hbase_queries.py` against HBase `alertes` after a test-period replay (view `fraud_dw.alertes_v`, DDL in `hive/hbase_alertes.hql`).\n"]
    for path in QUERIES:
        sql = path.read_text(encoding="utf-8")
        parts.append(f"## `{path.name}`\n\n```sql\n{sql.strip()}\n```\n\n{table(run(BEELINE + ['-f', f'/workspace/hive/queries/{path.name}']))}\n")

    hive_n = int(run(BEELINE + ["-e", "SELECT count(*) FROM fraud_dw.alertes_hbase"]).split()[-1])
    scan = run(["docker", "exec", "fraud-spark", "python3", "/workspace/streaming/export_alert_ids.py", "/workspace/data/eval/_hive_check_ids.txt"])
    hbase_n = int(re.search(r"^(\d+) alert ids", scan, re.M).group(1))
    (ROOT / "data" / "eval" / "_hive_check_ids.txt").unlink(missing_ok=True)
    start = json.loads((ROOT / "data" / "eval" / "scorer_start_offsets.json").read_text())["alertes"]
    ends = run(["docker", "exec", "fraud-kafka", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:29092",
                "--topic", "alertes", "--time", "-1"])
    kafka_n = sum(int(l.split(":")[2]) - start[l.split(":")[1]] for l in ends.split() if l.count(":") == 2)
    ok = hive_n == hbase_n == kafka_n
    parts.append(f"## Cross-check\n\n| Source | alerts |\n|---|---:|\n| Hive (`alertes_hbase`) | {hive_n} |\n| HBase `alertes` scan | {hbase_n} |\n"
                 f"| Kafka `alertes` topic since the last reset (end offsets - start offsets) | {kafka_n} |\n\n**{'EQUAL' if ok else 'MISMATCH'}**\n")
    OUT.write_text("\n".join(parts), encoding="utf-8")
    print(f"hive={hive_n} hbase={hbase_n} kafka={kafka_n} -> {'EQUAL' if ok else 'MISMATCH'}; wrote {OUT}")


if __name__ == "__main__":
    main()
