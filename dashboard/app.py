"""Streamlit dashboard, written for people who are not data engineers.

streamlit run dashboard/app.py --server.port 8501
Runs on the host (HBase Thrift localhost:9090, HiveServer2 localhost:10000). The overview refreshes itself with
st.fragment(run_every=...): only that block reruns, never the whole page.
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
import data  # noqa: E402
from simulator import simulator_page  # noqa: E402
from compare_page import compare_page  # noqa: E402
from controls_page import NAMES, controls_page  # noqa: E402
from pipeline_page import pipeline_page  # noqa: E402
from batch_page import batch_page  # noqa: E402
from import_page import import_page  # noqa: E402
import prediction_page as prediction_mod  # noqa: E402
import simulator  # noqa: E402
from prediction_page import prediction_page  # noqa: E402

REFRESH_S = 2
# Streamlit has no Python call to change the theme, so the button picks it in Streamlit's own menu (as in ReqMind)
SWITCH_THEME = """<script>{
const menu = document.querySelector('[data-testid="stMainMenuButton"]');
menu.click();
setTimeout(() => {
  document.querySelector('[data-testid="stMainMenuItem-theme-THEME"]').click();
  if (document.querySelector('[data-testid="stMainMenuPopover"]')) menu.click();
}, 150);
}</script>"""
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
            "Risk": data.risk_level(r),
            "Chance it's fraud": data.fraud_chance(r["proba"]) if data.calibration() else r["proba"],
            "Payment time": str(r["ts"]).replace("T", " "),
            **({"Client": r["id_client"]} if with_client else {}),
            f"Amount ({data.CURRENCY})": r["montant_mad"],
            "Paid in": f"{r['ville']} ({r['pays']})",
            "Client's home city": p["home_city"] if p else "-",
            "Shop type": str(r["categorie"]).replace("_", " "),
            "How": CHANNELS.get(r["canal"], r["canal"]),
            "Why it stands out": data.why_flagged(r, p),
        })
    return pd.DataFrame(out)


def show_alerts(rows: list[dict], with_client: bool = True, height: int | str = "auto") -> None:
    df = alerts_frame(rows, with_client)
    st.dataframe(
        df.style.map(lambda v: RISK_COLOURS.get(v, ""), subset=["Risk"]),
        hide_index=True, width="stretch", height=height,
        column_config={
            f"Amount ({data.CURRENCY})": st.column_config.NumberColumn(format="%.2f"),
            "Chance it's fraud": st.column_config.ProgressColumn(
                min_value=0.0, max_value=1.0, format="percent",
                help="Share of payments with a similar model score that turned out to be fraud, "
                     "measured on days the model was not trained on. High: 50% or more; Medium: 15% or more."),
            "Why it stands out": st.column_config.TextColumn(width="medium"),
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
        n = st.session_state.get("rows", 25)
        if st.session_state.get("high_only", True):  # High follows the measured fraud rate, so filter here
            rows = [a for a in data.latest_alerts(conn, 5000, "all") if data.risk_level(a) == "High"][:n]
        else:
            rows = data.latest_alerts(conn, n, "all")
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
    st.markdown("Find a client by name, by the last 4 digits of their card or by client number, and see their habits "
                "next to the payments that were flagged.")
    d = prediction_mod.client_directory()
    label = {r.c_id: f"{r.name} · •••• {str(r.card)[-4:]} · {r.c_id}" for r in d.itertuples()}
    client = st.selectbox("Client", list(label), index=None, format_func=label.get, key="lookup_client",
                          placeholder="Type a name, the last 4 card digits or a client number (C001138)")
    if not client:
        st.caption("Start typing: the list narrows as you type. Client numbers are also in the overview table.")
        return
    try:
        p = data.client_profile(hbase(), client)
        history = data.client_history(hbase(), client, 500)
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
    try:
        sims = simulator.sim_results_for(client)
    except Exception:  # Kafka down: the page still shows the profile and alerts
        sims = []
    payments = client_payments(client, history, sims)
    st.subheader("Payments for this client")
    if payments.empty:
        st.info("No alert and no simulated payment for this client.", icon=":material/check_circle:")
        return
    f = payment_filters(payments)
    st.caption(f"{len(f)} of {len(payments)} payments. Click a row to open its details")
    pick = st.dataframe(
        f[["Payment time", "Payment", "Source", "Amount", "Shop type", "Paid in", "Score", "Decision"]],
        hide_index=True, width="stretch", on_select="rerun", selection_mode="single-row", key="client_rows",
        column_config={"Amount": st.column_config.NumberColumn(f"Amount ({data.CURRENCY})", format="%.2f"),
                       "Score": st.column_config.NumberColumn("Live score", format="%.4f"),
                       "Payment time": st.column_config.DatetimeColumn(format="D MMM YYYY, HH:mm")})
    rows = pick.selection.rows
    if rows:
        payment_details(client, f.iloc[rows[0]], p)


def client_payments(client: str, alerts: list[dict], sims: list[dict]) -> pd.DataFrame:
    """Alerts (HBase) and simulated payments (Kafka sim_results, details read back from `transactions`) as one list."""
    out = [{"Payment": a["id_transaction"], "ts": a["ts"], "Amount": a["montant_mad"], "shop": a["categorie"],
            "ville": a["ville"], "pays": a["pays"], "canal": a["canal"], "Score": a["proba"], "Decision": "Alert",
            "Source": "Simulated" if a["id_transaction"].startswith("SIM-") else "Replay", "model": "xgb",
            "latency_ms": a.get("latency_ms"), "lat": None, "lon": None} for a in alerts]
    flagged = {a["id_transaction"] for a in alerts}
    rest = [x for x in sims if x["id_transaction"] not in flagged]
    try:
        sent = simulator.sim_payments(rest) if rest else {}
    except Exception:
        sent = {}
    for x in rest:
        tx = sent.get(x["id_transaction"], {})
        out.append({"Payment": x["id_transaction"], "ts": tx.get("ts"), "Amount": tx.get("montant"),
                    "shop": tx.get("categorie"), "ville": tx.get("ville"), "pays": tx.get("pays"), "canal": tx.get("canal"),
                    "Score": x.get("proba"), "Source": "Simulated", "model": x.get("model"), "latency_ms": None,
                    "Decision": "Rejected" if x.get("rejected") else ("Alert" if x.get("alert") else "No alert"),
                    "lat": tx.get("merch_lat"), "lon": tx.get("merch_long")})
    d = pd.DataFrame(out)
    if d.empty:
        return d
    d["Payment time"] = pd.to_datetime(d["ts"], errors="coerce")
    d["Shop type"] = d["shop"].fillna("-").astype(str).str.replace("_", " ")
    d["Paid in"] = [f"{v} ({c})" if isinstance(v, str) else "-" for v, c in zip(d["ville"], d["pays"])]
    return d.sort_values("Payment time", ascending=False, na_position="last").reset_index(drop=True)


def payment_filters(d: pd.DataFrame) -> pd.DataFrame:
    with st.container(border=True):
        c1, c2, c3, c4 = st.columns([3, 3, 2, 2])
        days = d["Payment time"].dropna()
        if len(days):
            lo, hi = days.min().date(), days.max().date()
            span = c1.date_input("Payment date", (lo, hi), min_value=lo, max_value=hi, key="cp_days")
        amt_hi = float(d["Amount"].max()) if d["Amount"].notna().any() else 0.0
        amount = c2.slider(f"Amount ({data.CURRENCY})", 0.0, max(amt_hi, 1.0), (0.0, max(amt_hi, 1.0)), key="cp_amount")
        decision = c3.pills("Decision", ["Alert", "No alert", "Rejected"], selection_mode="multi",
                            default=["Alert", "No alert", "Rejected"], key="cp_decision")
        source = c4.pills("Source", ["Simulated", "Replay"], selection_mode="multi", default=["Simulated", "Replay"],
                          key="cp_source", help="Simulated: sent from Simulate payments (SIM- ids). Replay: the Kaggle "
                                                "payments replayed through the pipeline")
    keep = d["Decision"].isin(decision) & d["Source"].isin(source)
    keep &= d["Amount"].isna() | d["Amount"].between(*amount)
    if len(days) and isinstance(span, tuple) and len(span) == 2:
        day = d["Payment time"].dt.date
        keep &= d["Payment time"].isna() | ((day >= span[0]) & (day <= span[1]))
    return d[keep]


def payment_details(client: str, r: pd.Series, p: dict | None) -> None:
    with st.container(border=True):
        st.markdown(f"**Payment {r['Payment']}**  \n{r['Source']} payment, scored live by "
                    f"{NAMES.get(r['model'], r['model'] or 'the model')}")
        with st.container(horizontal=True):
            st.metric("Amount", f"{r['Amount']:,.2f} {data.CURRENCY}" if pd.notna(r["Amount"]) else "-", border=True)
            st.metric("When", f"{r['Payment time']:%d %b %Y, %H:%M}" if pd.notna(r["Payment time"]) else "-", border=True)
            st.metric("Live score", f"{r['Score']:.2%}" if pd.notna(r["Score"]) else "-", border=True)
            st.metric("Decision", r["Decision"], border=True)
        bits = [f"Shop type: {r['Shop type']}", f"paid in {r['Paid in']}",
                f"how: {CHANNELS.get(r['canal'], r['canal'])}" if isinstance(r["canal"], str) else None,
                f"alert stored {r['latency_ms'] / 1000:.1f} s after the payment reached Kafka" if pd.notna(r["latency_ms"]) else None]
        st.markdown(" · ".join(b for b in bits if b))
        if pd.notna(r["Amount"]):
            st.markdown("**What stands out against the client's habits:** " + data.why_flagged(
                {"pays": r["pays"], "ville": r["ville"], "ts": r["ts"], "montant_mad": r["Amount"]}, p))
        if pd.isna(r["Amount"]) or not isinstance(r["shop"], str):
            st.caption("The payment's own fields are no longer in Kafka, so only the live score is shown")
            return
        try:  # the payment's 24 features, from the card's real payments before it
            d = prediction_mod.client_directory()
            card = int(d.loc[d["c_id"] == client, "card"].iloc[0])
            row = prediction_mod._clients().loc[card]
            static = prediction_mod.explain.xf.static_from_row(row.to_dict())
            ts = pd.Timestamp(r["Payment time"]).strftime("%Y-%m-%dT%H:%M:%S")
            lat = r["lat"] if pd.notna(r["lat"]) else static["lat"]
            lon = r["lon"] if pd.notna(r["lon"]) else static["long"]
            x = [float(v) for v in prediction_mod.explain.client_features(
                prediction_mod._history(card), static, ts, float(r["Amount"]), r["shop"], lat, lon)]
        except Exception as exc:
            st.caption(f"Prediction not available for this payment ({type(exc).__name__})")
            return
        key = f"ran_{r['Payment']}"
        if st.button("Run prediction", icon=":material/play_arrow:", key=f"btn_{r['Payment']}",
                     help="Scores this payment offline with XGBoost, Keras and the Spark MLlib Random Forest, "
                          "from the card's payments before it. Nothing is saved"):
            st.session_state[key] = True
        if st.session_state.get(key):
            thr = prediction_mod._load(prediction_mod.TABLE.stat().st_mtime)[1]
            prediction_mod.model_cards(prediction_mod.score_all(x), thr, x, None)
            st.caption("The live score above can differ: the live card state also holds earlier simulated payments")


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
    st.caption("Totals over the whole history (1.85 million payments), computed by the data warehouse (Hive)")
    with st.container(horizontal=True, vertical_alignment="center"):
        if st.button("Load fresh from Hive", icon=":material/refresh:"):
            with st.spinner("Asking Hive, about 20 seconds"):
                try:
                    data.hive_indicators()
                except Exception as exc:
                    st.warning(f"Hive is not answering ({type(exc).__name__}). It is stopped by default to save memory: "
                               "start it on the Demo controls page, wait about a minute, then load again",
                               icon=":material/power_off:")
        saved = data.saved_hive_indicators()
        if saved:
            st.caption(f"Showing the results Hive returned on {datetime.fromtimestamp(saved[1]):%d %b %Y at %H:%M}")
    if not saved:
        st.info("No Hive results saved yet. Start Hive on the Demo controls page, then load them here. The batch "
                "queries' saved results are on the Batch jobs page", icon=":material/table:")
        return
    ind = saved[0]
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
        st.caption("Share of each channel's payments made between 10 pm and 6 am; fraud is more common at night.")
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
    page = st.navigation({
        "Live monitoring": [
            st.Page(overview_page, title="Overview", icon=":material/dashboard:", default=True),
            st.Page(client_page, title="Look up a client", icon=":material/person_search:", url_path="client"),
            st.Page(check_page, title="How well is it working?", icon=":material/fact_check:", url_path="check"),
        ],
        "Pipeline": [
            st.Page(pipeline_page, title="Pipeline", icon=":material/account_tree:", url_path="pipeline"),
            st.Page(batch_page, title="Batch jobs", icon=":material/schedule:", url_path="batch"),
            st.Page(stats_page, title="Payment statistics", icon=":material/bar_chart:", url_path="stats"),
        ],
        "Models": [
            st.Page(compare_page, title="Model comparison", icon=":material/compare_arrows:", url_path="models"),
            st.Page(prediction_page, title="Prediction", icon=":material/target:", url_path="prediction"),
        ],
        "Simulation and import": [
            st.Page(simulator_page, title="Simulate payments", icon=":material/science:", url_path="simulate"),
            st.Page(import_page, title="Import a dataset", icon=":material/upload_file:", url_path="import"),
        ],
        "Demo": [
            st.Page(controls_page, title="Demo controls", icon=":material/tune:", url_path="controls"),
        ],
    }, expanded=True)  # sidebar sections fold open and closed, as in the ReqMind app
    with st.sidebar:
        if st.button("Light / dark mode", icon=":material/contrast:", key="switch_theme", width="stretch"):
            theme = "Light" if st.context.theme.type == "dark" else "Dark"
            st.html(SWITCH_THEME.replace("THEME", theme), unsafe_allow_javascript=True)
        with st.expander("About this demo", icon=":material/info:"):
            st.markdown(f"**Live model**  \n{NAMES.get(data.active_model(), data.active_model())}\n\n"
                        "**Data**  \nKaggle Sparkov: 999 cardholders, 1.85 million payments, 2024 to 2026\n\n"
                        "**Test period**  \n4 Jun to 20 Sep 2026, never seen in training")
    page.run()
