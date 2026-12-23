"""'Pipeline' page: the whole system as a graph (live path on top, batch path below) with status and numbers per
stage, then the same stages as a list. Follows the graph view + list view pattern of pipeline tools (Airflow,
Databricks): control plane (is it running, how late) next to data plane (how many rows)."""

from __future__ import annotations

import os
import time

import pandas as pd
import streamlit as st

import batch_page as batch
import controls_page as controls
import data

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
OK, WARN, IDLE, DOWN = "ok", "warn", "idle", "down"
LABEL = {OK: "Running", WARN: "Behind", IDLE: "Idle", DOWN: "Down"}
STAGE_CONTAINERS = {"kafka": ["fraud-kafka"], "scorer": ["fraud-spark"], "hbase": ["fraud-hbase"],
                    "ui": ["fraud-dashboard", "fraud-api"], "bronze": ["fraud-namenode", "fraud-datanode"],
                    "pig": ["fraud-pig"], "mr": ["fraud-resourcemanager", "fraud-nodemanager"], "hive": ["fraud-hive"]}
UP = {"running", "healthy"}


def container_text(stage: str, states: dict) -> str:
    """One word for a stage's Docker containers: up, starting, unhealthy or stopped (worst one wins)."""
    names = STAGE_CONTAINERS.get(stage)
    if not names:
        return ""
    if not states:
        return "unknown"
    got = [states.get(n, "missing") for n in names]
    if all(g in UP for g in got):
        return "up"
    for word in ("unhealthy", "starting"):
        if word in got:
            return word
    return "stopped"


@st.cache_resource
def kafka_consumer():
    from kafka import KafkaConsumer
    return KafkaConsumer(bootstrap_servers=[BOOTSTRAP], request_timeout_ms=5000, api_version_auto_timeout_ms=5000)


def kafka_end_offsets(topic: str = "transactions") -> dict[str, int] | None:
    from kafka import TopicPartition
    try:
        c = kafka_consumer()
        parts = c.partitions_for_topic(topic) or set()
        return {str(tp.partition): off for tp, off in c.end_offsets([TopicPartition(topic, p) for p in parts]).items()}
    except Exception:
        return None


@st.cache_resource
def hbase():
    return data.connect()


def collect() -> tuple[list[dict], dict]:
    """One dict per stage: id, name, status, main figure, detail, and where it sits (live or batch)."""
    ctl = controls.status()
    try:
        conn = hbase()
        m, k = data.scorer_metrics(conn), data.kpis(conn)
        hbase_ok = True
    except Exception:
        m, k, hbase_ok = {"max_offset": {}, "updated_ms": 0}, {"scored": 0, "alerts_total": 0, "p50_ms": None}, False
    ends = kafka_end_offsets()
    in_kafka = sum(ends.values()) if ends else 0
    done = {p: o + 1 for p, o in m.get("max_offset", {}).items()}
    waiting = sum(max(0, e - done.get(p, data.start_offsets().get(p, e))) for p, e in (ends or {}).items())
    fresh = m.get("updated_ms", 0) > (time.time() - 60) * 1000
    scorer_on = ctl["scorer"] if ctl else fresh  # without the control API, a recent scorer heartbeat says it runs
    feeding = (ctl["replay"] or ctl["simulator"]) if ctl else fresh and waiting > 0
    model = controls.NAMES.get(m := (ctl["model"] if ctl else data.active_model()), m)
    pig, mr, hive = (batch.job_summary(j) for j in ("pig", "mr", "hive"))
    pig_rows = pig["numbers"].get("Payments read", "-")

    def batch_state(info: dict) -> str:
        return {"ok": OK, "failed": DOWN}.get(info["status"], IDLE)

    def last_run(info: dict) -> str:
        return f"ran {info['finished']:%d %b %H:%M}" if info.get("finished") else "not run yet"

    return [
        {"id": "src", "name": "Card payments", "lane": "live", "status": OK if feeding else IDLE,
         "figure": "999 cardholders", "detail": "Kaggle data, replay or simulator"},
        {"id": "kafka", "name": "Kafka", "lane": "live", "status": OK if ends is not None else DOWN,
         "figure": f"{in_kafka:,} messages", "detail": "topic transactions"},
        {"id": "scorer", "name": "Spark scorer", "lane": "live",
         "status": (WARN if waiting > 20000 else OK) if scorer_on else DOWN,
         "figure": f"{k['scored']:,} scored", "detail": f"{model}, {waiting:,} waiting"},
        {"id": "hbase", "name": "HBase", "lane": "live", "status": OK if hbase_ok else DOWN,
         "figure": f"{k['alerts_total']:,} alerts", "detail": "plus 999 client profiles"},
        {"id": "ui", "name": "Dashboard and API", "lane": "live", "status": OK if ctl else WARN,  # WARN: dashboard up, control API not answering
         "figure": "-" if k["p50_ms"] is None else f"{k['p50_ms'] / 1000:.1f} s delay", "detail": "payment to alert"},
        {"id": "bronze", "name": "HDFS bronze", "lane": "batch", "status": OK if pig_rows != "-" else IDLE,
         "figure": f"{pig_rows} rows", "detail": "raw copy of Kafka"},
        {"id": "pig", "name": "Pig cleaning", "lane": "batch", "status": batch_state(pig),
         "figure": f"{pig['numbers'].get('Clean rows written', '-')} clean", "detail": last_run(pig)},
        {"id": "mr", "name": "MapReduce", "lane": "batch", "status": batch_state(mr),
         "figure": f"{mr['numbers'].get('Days written', '-')} days", "detail": last_run(mr)},
        {"id": "hive", "name": "Hive warehouse", "lane": "batch", "status": batch_state(hive),
         "figure": f"{hive['numbers'].get('Queries run', '-')} queries", "detail": last_run(hive)},
    ], {"containers": (ctl or {}).get("containers", {}), "waiting": waiting, "fresh": fresh, "scored": k["scored"], "p50": k["p50_ms"], "alerts": k["alerts_total"]}


def graph(stages: list[dict], dark: bool) -> str:
    box = {"up": "#16a34a", "starting": "#d97706", "unhealthy": "#dc2626", "stopped": "#9aa0a6", "unknown": "#9aa0a6"}
    ink, muted, line, card = ("#e6e7e9", "#9aa0a6", "#3a3e44", "#1d1f22") if dark else ("#1c1f23", "#5f6368", "#c4c8cc", "#f4f5f6")
    dot = {OK: "#16a34a", WARN: "#d97706", IDLE: "#9aa0a6", DOWN: "#dc2626"}
    nodes = []
    for s in stages:
        label = (f'<<table border="0" cellspacing="2"><tr><td align="left"><font color="{dot[s["status"]]}">●</font> '
                 f'<b>{s["name"]}</b></td></tr><tr><td align="left"><font point-size="21">{s["figure"]}</font></td></tr>'
                 f'<tr><td align="left"><font color="{muted}" point-size="13">{s["detail"]}</font></td></tr>'
                 + (f'<tr><td align="left"><font color="{box[s["container"]]}" point-size="12">container {s["container"]}</font></td></tr>'
                    if s["container"] else "") + '</table>>')
        nodes.append(f'{s["id"]} [label={label}]')
    return f"""digraph {{
      rankdir=LR; bgcolor="transparent"; nodesep=0.5; ranksep=0.45;
      node [shape=box style="rounded,filled" fillcolor="{card}" color="{line}" fontcolor="{ink}" fontname="Helvetica" fontsize=15 margin="0.2,0.12"];
      edge [color="{muted}" arrowsize=0.6 fontname="Helvetica" fontsize=9 fontcolor="{muted}"];
      {'; '.join(nodes)};
      {{rank=same; src; kafka}} {{rank=same; scorer; bronze}} {{rank=same; hbase; pig}} {{rank=same; ui; mr}}
      ui -> hive [style=invis];
      src -> kafka; kafka -> scorer -> hbase -> ui;
      kafka -> bronze [label="  every message" style=dashed];
      bronze -> pig -> mr -> hive;
      pig -> hive [style=dashed];
    }}"""


@st.fragment(run_every=5)
def live_view() -> None:
    stages, k = collect()
    states = k["containers"]
    for st_ in stages:
        st_["container"] = container_text(st_["id"], states)
    with st.container(horizontal=True):
        st.metric("Payments scored", f"{k['scored']:,}", border=True)
        st.metric("Waiting in Kafka", f"{k['waiting']:,}", border=True,
                  help="Payments in Kafka that the scorer has not read yet. Near zero means it keeps up")
        st.metric("Delay, median", "-" if k["p50"] is None else f"{k['p50'] / 1000:.1f} s", border=True,
                  help="From a payment entering Kafka to its alert being stored, last 5 minutes")
        st.metric("Alerts stored", f"{k['alerts']:,}", border=True)
    with st.container(border=True):
        st.graphviz_chart(graph(stages, st.context.theme.type == "dark"), width="stretch")
        st.caption("Top row: the live path, a payment is scored within seconds. Bottom row: the batch path, rebuilt "
                   "from the same Kafka messages. Dot: green running, orange behind, grey idle, red down. The last line is "
                   "the state of the stage's Docker container")
    st.subheader("Stages")
    st.dataframe(pd.DataFrame([{"Stage": s["name"], "Path": s["lane"].capitalize(), "Status": LABEL[s["status"]],
                                "Container": s["container"] or "-", "Volume": s["figure"], "Detail": s["detail"]}
                               for s in stages]),
                 hide_index=True, width="stretch")


def pipeline_page() -> None:
    st.title("Pipeline")
    st.caption("Every part of the system with its state, refreshed every 5 seconds")
    live_view()
