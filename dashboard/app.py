"""Streamlit dashboard. Runs on the host (HBase Thrift localhost:9090, HiveServer2 localhost:10000): no extra container, no extra RAM.

streamlit run dashboard/app.py --server.port 8501
Live panels refresh with st.fragment(run_every=1): only the fragment reruns, never the whole page.
"""

from __future__ import annotations

import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
import data  # noqa: E402

REFRESH_S = 1

st.set_page_config(page_title="Fraud detection - live", layout="wide")


@st.cache_resource
def hbase():
    return data.connect()


def feed_frame(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame([{
        "severity": r["badge"], "scored at": datetime.fromtimestamp(r["scored_at_ms"] / 1000).strftime("%H:%M:%S"),
        "client": r["id_client"], "category": r["categorie"], "channel": r["canal"], "city": r["ville"],
        "amount (MAD)": r["montant_mad"], "proba": r["proba"], "latency (ms)": r["latency_ms"],
        "transaction": r["id_transaction"],
    } for r in rows])


FEED_CONFIG = {
    "amount (MAD)": st.column_config.NumberColumn(format="%.2f"),
    "proba": st.column_config.ProgressColumn(min_value=0.0, max_value=1.0, format="%.3f"),
    "latency (ms)": st.column_config.NumberColumn(format="%d"),
}

st.sidebar.title("Live feed")
show_all = st.sidebar.toggle("Show all severities (default: high only)", value=False)
feed_size = st.sidebar.slider("Alerts shown", 10, 100, 25, step=5)
st.sidebar.divider()
client = st.sidebar.text_input("Client history (e.g. C001956)").strip()

tab_live, tab_hive, tab_eval = st.tabs(["Live", "Hive indicators", "Evaluation"])


@st.fragment(run_every=REFRESH_S)
def live_panel():
    t0 = time.perf_counter()
    conn = hbase()
    try:
        alerts = data.latest_alerts(conn, feed_size, "all" if show_all else "high")
        k = data.kpis(conn)
    except Exception as exc:  # keep polling: the next tick retries (connection is rebuilt by data.Hbase)
        st.warning(f"HBase unreachable, retrying every {REFRESH_S} s: {type(exc).__name__}")
        return
    cost_ms = (time.perf_counter() - t0) * 1000

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Alerts / min", k["alerts_per_min"])
    c2.metric("Transactions scored", f"{k['scored']:,}")
    c3.metric("Alerts (total)", f"{k['alerts_total']:,}")
    c4.metric("Latency p50 (5 min)", "-" if k["p50_ms"] is None else f"{k['p50_ms'] / 1000:.2f} s")
    c5.metric("Latency p95 (5 min)", "-" if k["p95_ms"] is None else f"{k['p95_ms'] / 1000:.2f} s")

    left, right = st.columns([4, 1])
    with left:
        st.subheader("Alert feed" + ("" if show_all else " (high severity)"))
        if alerts:
            st.dataframe(feed_frame(alerts), hide_index=True, use_container_width=True, column_config=FEED_CONFIG, height=640)
        else:
            st.info("No alert yet.")
    with right:
        st.subheader("Rejects")
        st.dataframe(pd.DataFrame({"reason": list(k["rejects"]), "count": list(k["rejects"].values())}),
                     hide_index=True, use_container_width=True)
        st.caption("duplicate = rejected as duplicate + dropped by the 10-min watermark dedupe (derived from Kafka offsets).")
    newest = alerts[0]["id_transaction"] if alerts else "-"
    st.caption(f"refresh {REFRESH_S} s - poll cost {cost_ms:.0f} ms - {datetime.now():%H:%M:%S} - newest {newest}")


with tab_live:
    live_panel()
    if client:
        st.subheader(f"Alert history of {client}")
        history = data.client_history(hbase(), client, 50)
        st.dataframe(feed_frame(history), hide_index=True, use_container_width=True, column_config=FEED_CONFIG) if history \
            else st.info("No alert for this client.")

with tab_hive:
    st.caption("Queries run on HiveServer2 (silver_transactions, alertes_v over HBase); about 20 s, loaded on demand.")
    if st.button("Load / refresh Hive indicators"):
        with st.spinner("Hive..."):
            st.session_state["hive"] = data.hive_indicators()
            st.session_state["hive_at"] = datetime.now().strftime("%H:%M:%S")
    ind = st.session_state.get("hive")
    if ind:
        st.caption(f"computed at {st.session_state['hive_at']}")
        a, b = st.columns(2)
        with a:
            st.subheader("Volume per day")
            vol = pd.DataFrame(ind["volume_per_day"])
            st.bar_chart(vol.set_index("day")["tx_count"])
            st.subheader("Night share (00-05h) per channel")
            night = pd.DataFrame(ind["night_share"]).astype({"night_pct": float})
            st.dataframe(night, hide_index=True, use_container_width=True)
        with b:
            st.subheader("Volume per category")
            st.dataframe(pd.DataFrame(ind["volume_per_category"]), hide_index=True, use_container_width=True)
            st.subheader("Top clients by alerts")
            st.dataframe(pd.DataFrame(ind["top_alert_clients"]), hide_index=True, use_container_width=True)


@st.fragment(run_every=5)
def eval_panel():
    conn = hbase()
    injected = data.injected_frauds()
    hit, total = data.injected_detected(conn, injected) if injected else (0, 0)
    prec = data.alert_precision(conn)
    a, b, c = st.columns(3)
    a.metric("Injected frauds detected", f"{hit} / {total}")
    b.metric("Alerts that are labelled frauds (TP)", f"{prec['tp']} / {prec['alerts']}")
    c.metric("False positives", prec["fp"])
    st.caption("Source: data/eval/injected_fraud_ids.csv and replay_labels.csv (ground truth lives only in data/eval, never in the stream). "
               "The evaluation tab scans `alertes` every 5 s and is not part of the live path.")


with tab_eval:
    eval_panel()
