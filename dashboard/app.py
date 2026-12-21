"""Streamlit dashboard, written for people who are not data engineers.

streamlit run dashboard/app.py --server.port 8501
Runs on the host (HBase Thrift localhost:9090, HiveServer2 localhost:10000). The overview refreshes itself with
st.fragment(run_every=...): only that block reruns, never the whole page.
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
import data  # noqa: E402

REFRESH_S = 2
RISK_COLOURS = {"High": "background-color: #fde2e1; color: #8a1c13", "Medium": "background-color: #fff1d6; color: #7a4a00"}
CHANNELS = {"en_ligne": "online", "carte_presente": "card in shop", "mobile": "mobile", "distributeur": "cash machine"}

st.set_page_config(page_title="Card fraud monitor", page_icon=":material/shield:", layout="wide")


@st.cache_resource
def hbase():
    return data.connect()


@st.cache_data(ttl=30, max_entries=2000, show_spinner=False)
def profile(id_client: str):
    return data.client_profile(hbase(), id_client)


def when(value: int | None, unit: str = "ms") -> str:
    if not value:
        return "-"
    return datetime.fromtimestamp(value / (1000 if unit == "ms" else 1)).strftime("%d %b %Y, %H:%M:%S")


def alerts_frame(rows: list[dict], with_client: bool = True) -> pd.DataFrame:
    out = []
    for r in rows:
        p = profile(r["id_client"])
        out.append({
            "Risk": data.RISK_LABEL.get(r.get("severity", ""), r.get("severity", "")),
            "Payment time": str(r["ts"]).replace("T", " "),
            **({"Client": r["id_client"]} if with_client else {}),
            f"Amount ({data.CURRENCY})": r["montant_mad"],
            "Paid in": f"{r['ville']} ({r['pays']})",
            "Client's home city": p["home_city"] if p else "-",
            "Shop type": str(r["categorie"]).replace("_", " "),
            "How": CHANNELS.get(r["canal"], r["canal"]),
            "Why it stands out": data.why_flagged(r, p),
            "Risk score": r["proba"],
        })
    return pd.DataFrame(out)


def show_alerts(rows: list[dict], with_client: bool = True, height: int | str = "auto") -> None:
    df = alerts_frame(rows, with_client)
    st.dataframe(
        df.style.map(lambda v: RISK_COLOURS.get(v, ""), subset=["Risk"]),
        hide_index=True, width="stretch", height=height,
        column_config={
            f"Amount ({data.CURRENCY})": st.column_config.NumberColumn(format="%.2f"),
            "Risk score": st.column_config.ProgressColumn(
                min_value=0.0, max_value=1.0, format="%.2f",
                help="The model's estimated chance that the payment is fraud (0 = normal, 1 = fraud)."),
            "Why it stands out": st.column_config.TextColumn(width="large"),
        },
    )


# ---------------------------------------------------------------- overview
def overview_page() -> None:
    st.title("Card fraud monitor")
    st.markdown(
        "Every card payment is checked by a fraud model **within a few seconds**. "
        "Payments the model finds suspicious appear below, newest first, so someone can call the client or block the card."
    )
    with st.container(horizontal=True, vertical_alignment="bottom"):
        st.toggle("Show only high risk", value=True, key="high_only")
        st.slider("Rows shown", 10, 100, 25, step=5, key="rows", width=300)
    live_overview()


@st.fragment(run_every=REFRESH_S)
def live_overview() -> None:
    conn = hbase()
    try:
        k = data.kpis(conn)
        m = data.scorer_metrics(conn)
        rows = data.latest_alerts(conn, st.session_state.get("rows", 25),
                                  "high" if st.session_state.get("high_only", True) else "all")
    except Exception as exc:  # the next tick retries; the connection is rebuilt by data.Hbase
        st.warning(f"The fraud database is not answering right now; retrying every {REFRESH_S} s ({type(exc).__name__}).")
        return

    with st.container(horizontal=True):
        st.metric("Payments checked", f"{k['scored']:,}", border=True)
        st.metric("Payments flagged", f"{k['alerts_total']:,}", border=True)
        st.metric("Share flagged", f"{k['alerts_total'] / k['scored']:.1%}" if k["scored"] else "-", border=True)
        st.metric("Last update", when(m.get("updated_ms")), border=True)
    st.caption("Flagged means the model found the payment suspicious enough to check. "
               "It is not a confirmed fraud: some flagged payments turn out to be normal.")

    st.subheader("Suspicious payments")
    if rows:
        show_alerts(rows, height=560)
    else:
        st.info("No suspicious payment yet. They appear here as soon as the model flags one.", icon=":material/check_circle:")
    st.caption("**High**: the model is very confident; check these first. **Medium**: above the alert level, less certain. "
               "*Why it stands out* lists simple checks against the client's habits; the model itself weighs about 25 details.")


# ---------------------------------------------------------------- client lookup
def client_page() -> None:
    st.title("Look up a client")
    st.markdown("Type a client number to see their habits next to the payments that were flagged.")
    client = st.text_input("Client number", placeholder="for example C001138", max_chars=12).strip().upper()
    if not client:
        st.caption("Client numbers start with C followed by six digits. You can copy one from the overview table.")
        return
    try:
        p = data.client_profile(hbase(), client)
        history = data.client_history(hbase(), client, 50)
    except Exception as exc:
        st.warning(f"The fraud database is not answering right now ({type(exc).__name__}). Try again in a moment.")
        return
    if p is None and not history:
        st.info(f"No client {client} in the system. Check the number.", icon=":material/person_search:")
        return

    st.subheader(f"Client {client}")
    if p:
        with st.container(horizontal=True):
            st.metric("Home city", p["home_city"], border=True)
            st.metric("Usual amount", f"{p['usual_amount']:,.2f} {data.CURRENCY}" if p["usual_amount"] else "-", border=True)
            st.metric("Payments on record", f"{p['payments']:,}", border=True)
            st.metric("Last payment in", p["last_city"] or "-", border=True)
        st.caption(f"Age {p['age']}, {p['segment']} customer since {p['client_since']}. "
                   f"Usual amount = average of all their payments. Last payment: {when(p['last_ts'], 's')}. "
                   f"Latest amounts ({data.CURRENCY}): " + ", ".join(f"{a:,.2f}" for a in p["last_amounts"]) + ".")
    st.subheader("Flagged payments for this client")
    if history:
        show_alerts(history, with_client=False)
        st.caption("Compare *Paid in* and *Amount* with the client's home city and usual amount above.")
    else:
        st.info("No alert for this client.", icon=":material/check_circle:")


# ---------------------------------------------------------------- model check
def check_page() -> None:
    st.title("How well is it working?")
    st.markdown("This demo replays payments whose true outcome is known, so the alerts can be checked against reality.")
    results_block()


@st.fragment(run_every=5)
def results_block() -> None:
    conn = hbase()
    injected = data.injected_frauds()
    hit, total = data.injected_detected(conn, injected) if injected else (0, 0)
    prec = data.alert_precision(conn)
    with st.container(horizontal=True):
        if total:  # only when frauds were planted in the replay on purpose
            st.metric("Planted frauds caught", f"{hit} of {total}", border=True)
        st.metric("Alerts that were real fraud", f"{prec['tp']:,} of {prec['alerts']:,}", border=True)
        st.metric("False alarms", f"{prec['fp']:,}", border=True)
    st.caption(("*Planted frauds*: known frauds slipped into the replay on purpose. " if total else "")
               + "*Real fraud*: alerts whose payment is marked as fraud in the answer file. "
               "*False alarms*: flagged payments that were normal.")

    with st.expander("Technical details (for engineers)"):
        k = data.kpis(conn)
        with st.container(horizontal=True):
            st.metric("Alerts in the last minute", k["alerts_per_min"])
            st.metric("Delay, median (5 min)", "-" if k["p50_ms"] is None else f"{k['p50_ms'] / 1000:.2f} s")
            st.metric("Delay, 95% under (5 min)", "-" if k["p95_ms"] is None else f"{k['p95_ms'] / 1000:.2f} s")
        st.dataframe(pd.DataFrame({"Rejected message reason": list(k["rejects"]), "Count": list(k["rejects"].values())}),
                     hide_index=True, width="content")
        st.caption("Delay = time from the payment entering Kafka to the alert being stored. "
                   "Rejected messages were unreadable, duplicated or for an unknown client.")


# ---------------------------------------------------------------- statistics (Hive)
def stats_page() -> None:
    st.title("Payment statistics")
    st.markdown("Totals over the whole history, computed by the data warehouse (Hive). Loading takes about 20 seconds.")
    if st.button("Load statistics", icon=":material/bar_chart:"):
        with st.spinner("Asking Hive..."):
            try:
                st.session_state["hive"] = data.hive_indicators()
                st.session_state["hive_at"] = datetime.now().strftime("%H:%M:%S")
            except Exception as exc:
                st.warning(f"Hive is not answering ({type(exc).__name__}). It may be stopped to save memory.")
    ind = st.session_state.get("hive")
    if not ind:
        return
    st.caption(f"Loaded at {st.session_state['hive_at']}.")
    left, right = st.columns(2)
    with left:
        st.subheader("Payments per day")
        vol = pd.DataFrame(ind["volume_per_day"]).rename(columns={"day": "Day", "tx_count": "Payments"})
        st.bar_chart(vol, x="Day", y="Payments", x_label="Day", y_label="Payments")
        st.caption("Number of payments each day of the test period.")
        st.subheader("Night payments by channel")
        night = pd.DataFrame(ind["night_share"]).astype({"night_pct": float})
        night["canal"] = night["canal"].map(lambda c: CHANNELS.get(c, c))
        night = night.rename(columns={"canal": "Channel", "total_tx": "Payments", "night_pct": "Share at night (%)"})
        st.dataframe(night, hide_index=True, width="stretch")
        st.caption("Share of each channel's payments made between midnight and 6 am; fraud is more common at night.")
    with right:
        st.subheader("Payments by shop type")
        cat = pd.DataFrame(ind["volume_per_category"]).rename(
            columns={"categorie": "Shop type", "tx_count": "Payments", "avg_montant": f"Average amount ({data.CURRENCY})"})
        st.dataframe(cat, hide_index=True, width="stretch")
        st.caption("How many payments each kind of shop received, and their average amount.")
        st.subheader("Clients with the most alerts")
        top = pd.DataFrame(ind["top_alert_clients"]).rename(
            columns={"id_client": "Client", "alerts": "Alerts", "high_alerts": "High risk", "total_mad": f"Total flagged ({data.CURRENCY})"})
        st.dataframe(top, hide_index=True, width="stretch")
        st.caption("Clients to look at first. Open one in *Look up a client*.")


if __name__ == "__main__":  # Streamlit runs the script as __main__; tests import the pages instead
    page = st.navigation([
        st.Page(overview_page, title="Overview", icon=":material/dashboard:", default=True),
        st.Page(client_page, title="Look up a client", icon=":material/person_search:", url_path="client"),
        st.Page(check_page, title="How well is it working?", icon=":material/fact_check:", url_path="check"),
        st.Page(stats_page, title="Payment statistics", icon=":material/bar_chart:", url_path="stats"),
    ], position="top")
    page.run()
