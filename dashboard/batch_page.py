"""'Batch jobs' page: the last Pig, MapReduce and Hive runs (status, time, numbers) read from their logs, Hive's
10 query results from docs/hive_results.md, and confirmed rerun buttons (api/control.py /batch/{job})."""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import streamlit as st

import controls_page as controls

ROOT = Path(__file__).resolve().parents[1]
LOGS = ROOT / "data" / "eval" / "logs"
HIVE_MD = ROOT / "docs" / "hive_results.md"
STAMP = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)", re.M)
JOBS = {
    "pig": ("Pig: clean bronze into silver", "Reads every raw payment from HDFS bronze, drops bad and duplicate lines, "
            "flags bursts, writes silver. Runs on YARN as 6 MapReduce jobs."),
    "mr": ("MapReduce: daily totals", "A Java MapReduce job that counts payments and sums amounts per day from silver, "
           "written to HDFS gold."),
    "hive": ("Hive: warehouse tables and 10 queries", "Creates the warehouse tables over silver and gold, builds "
             "leak-free client features, then runs the 10 analysis queries below."),
}


def last_log(job: str) -> Path | None:
    """The newest log of a job: a rerun from this page (<job>_ui.log) or the last command-line run (<job>_999.log)."""
    logs = [p for p in (LOGS / f"{job}_ui.log", LOGS / f"{job}_999.log") if p.exists() and p.stat().st_size]
    return max(logs, key=lambda p: p.stat().st_mtime) if logs else None


def _num(pattern: str, text: str) -> int | None:
    m = re.search(pattern, text)
    return int(m.group(1)) if m else None


def job_summary(job: str) -> dict:
    """Status, finish time, duration and the job's own numbers, parsed from its log."""
    log = last_log(job)
    if log is None:
        return {"status": "never", "numbers": {}}
    text = log.read_text(encoding="utf-8", errors="replace")
    stamps = STAMP.findall(text)
    seconds = None
    if len(stamps) > 1:
        seconds = int((datetime.fromisoformat(stamps[-1]) - datetime.fromisoformat(stamps[0])).total_seconds())
    numbers: dict[str, str] = {}
    if job == "pig":
        ok = "RECONCILIATION HOLDS EXACTLY" in text
        for label, key in (("Payments read", "01_input_total"), ("Clean rows written", "02_valid_silver"),
                           ("Duplicates removed", "04_duplicates_removed"), ("Burst payments flagged", "06_burst_flagged_tx")):
            v = _num(rf"{key}\t(\d+)", text)
            if v is not None:
                numbers[label] = f"{v:,}"
        numbers["Rows in = rows out"] = "Yes" if ok else "No"
    elif job == "mr":
        ok = "Reduce output records" in text and "[run_mr] 4." in text
        for label, key in (("Rows read", r"Map input records=(\d+)"), ("Days written", r"Reduce output records=(\d+)")):
            v = _num(key, text)
            if v is not None:
                numbers[label] = f"{v:,}"
    else:
        ok = "Saved all 10 query outputs" in text
        numbers["Queries run"] = str(text.count("Executing query"))
        v = _num(r"Staged (\d+)", text.replace(",", ""))
        if v is not None:
            numbers["Labels staged"] = f"{v:,}"
    return {"status": "ok" if ok else "failed", "finished": datetime.fromtimestamp(log.stat().st_mtime),
            "seconds": seconds, "numbers": numbers, "log": log, "tail": text.splitlines()[-12:]}


def hive_results() -> list[dict]:
    """Each query of docs/hive_results.md: title, what it shows, and its result table."""
    if not HIVE_MD.exists():
        return []
    out = []
    for block in HIVE_MD.read_text(encoding="utf-8").split("\n## ")[1:]:
        title = block.split("\n", 1)[0].strip("` ")
        about = " ".join(line[2:] for line in block.splitlines() if line.startswith("> "))
        result = block.split("**Result:**", 1)[-1]
        rows = [[c.strip() for c in line.strip().strip("|").split("|")] for line in result.splitlines()
                if line.startswith("|")]
        table = pd.DataFrame(rows[1:], columns=rows[0]) if len(rows) > 1 else pd.DataFrame()
        out.append({"title": title, "about": about, "table": table})
    return out


def pretty_query(title: str) -> str:
    name = re.sub(r"^\d+_|\.hql$", "", title).replace("_", " ")
    return f"{title[:2]}. {name[:1].upper()}{name[1:]}"


def badge(status: str) -> str:
    return {"ok": ":green-badge[:material/check_circle: Succeeded]", "failed": ":red-badge[:material/error: Failed]",
            "running": ":orange-badge[:material/progress_activity: Running]",
            "never": ":gray-badge[Not run yet]"}[status]


def duration(seconds: int | None) -> str:
    if seconds is None:
        return "-"
    return f"{seconds // 60} min {seconds % 60:02d} s" if seconds >= 60 else f"{seconds} s"


@st.fragment(run_every=10)
def job_cards() -> None:
    s = controls.status()
    running = (s or {}).get("batch", {}).get("job")
    cols = st.columns(3, border=True)
    for col, (job, (title, about)) in zip(cols, JOBS.items()):
        info = job_summary(job)
        with col:
            st.markdown(f"**{title}**")
            st.markdown(badge("running" if running == job else info["status"]))
            st.caption(about)
            if info["status"] != "never":
                took = f" · took {duration(info['seconds'])}" if info["seconds"] else ""
                st.markdown(f"Last run {info['finished']:%d %b, %H:%M}{took}")
                st.table(pd.Series(info["numbers"], name="Value").rename_axis("Result"))
                with st.expander("Last log lines"):
                    st.code("\n".join(info["tail"]), language=None)
            confirm = st.checkbox("Rewrite the output in HDFS", key=f"ok_{job}")
            if st.button("Run again", key=f"run_{job}", icon=":material/replay:", disabled=not confirm or bool(running),
                         width="stretch"):
                if controls.call(f"batch/{job}", confirm=True):
                    st.toast(f"{title} started")


def batch_page() -> None:
    st.title("Batch jobs")
    st.caption("The batch side of the pipeline: Kafka keeps every payment in HDFS bronze, then Pig, MapReduce and Hive "
               "turn it into clean data, daily totals and warehouse tables. Numbers come from each job's last log")
    job_cards()

    st.subheader("Hive query results")
    results = hive_results()
    if not results:
        st.info("No Hive results yet. Run the Hive job above.", icon=":material/table:")
        return
    pick = st.selectbox("Query", range(len(results)), format_func=lambda i: pretty_query(results[i]["title"]))
    q = results[pick]
    st.caption(q["about"])
    st.dataframe(q["table"], hide_index=True, width="stretch")
    st.caption(f"Updated {datetime.fromtimestamp(HIVE_MD.stat().st_mtime):%d %b %Y, %H:%M} · docs/hive_results.md")
