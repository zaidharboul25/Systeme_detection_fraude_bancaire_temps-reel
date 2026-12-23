"""'Prediction' page: one payment from the test set (321,186 payments from 4 Jun 2026, the comparison's test set) and
what XGBoost, Keras and the Spark MLlib Random Forest each say about it. Reads data/eval/prediction_test_set.parquet,
written by experiments/real_data_models/prediction_table.py.
"""

from __future__ import annotations

import json
from pathlib import Path

import altair as alt
import numpy as np
import pandas as pd
import streamlit as st

import explain

ROOT = Path(__file__).resolve().parents[1]
TABLE = ROOT / "data" / "eval" / "prediction_test_set.parquet"
MODELS = (("p_xgb", "XGBoost"), ("p_keras", "Keras"), ("p_rf", "Random Forest (Spark MLlib)"))
FEATURES = {
    "amt": "Amount (USD)", "log_amt": "Amount, log", "hour": "Hour of day", "dow": "Day of week (0 = Monday)",
    "is_night": "Night payment (22 h to 6 h)", "category": "Shop type, coded", "is_online": "Online payment",
    "gender_f": "Cardholder is a woman", "age": "Cardholder age", "log_city_pop": "Home city population, log",
    "dist_home_km": "Distance from home (km)", "n_prev": "Earlier payments by this card",
    "mean_amt_prev": "Average earlier amount", "std_amt_prev": "Spread of earlier amounts",
    "amt_ratio_mean": "Amount / usual amount", "amt_z": "Amount vs usual, in spreads",
    "log_secs_since_prev": "Time since the last payment, log s", "dist_vs_usual": "Distance vs usual distance",
    "same_cat_prev_share": "Share of earlier payments in this shop type", "n_1h": "Payments in the last hour",
    "amt_1h": "Amount in the last hour", "n_24h": "Payments in the last 24 h", "amt_24h": "Amount in the last 24 h",
    "amt_vs_24h": "Amount / last 24 h amount",
}


@st.cache_data(max_entries=1)
def _load(mtime: float):  # mtime in the key: a rebuilt table shows at once
    t = pd.read_parquet(TABLE)
    t["day"] = pd.to_datetime(t["day"])
    t[list(FEATURES)] = t[list(FEATURES)].astype("float32")  # the container has little memory: halve the table
    for c in ("cardholder", "shop_type", "merchant", "city"):
        t[c] = t[c].astype("category")
    return t, json.loads(TABLE.with_suffix(".thresholds.json").read_text())


PRED = ROOT / "data" / "eval" / "predict"
UNITS = {"p_xgb": "exact SHAP values, in log-odds (the score before the final 0-1 squashing)",
         "p_rf": "path decomposition: how much each split on the feature moved the share of fraud rows, averaged over the "
                 "100 trees, in probability points",
         "p_keras": "how much the probability drops if the feature is set to its typical training value (a network has no "
                    "exact per-feature split), in probability points"}


@st.cache_resource
def _models():
    return explain.Models(PRED)


@st.cache_data(max_entries=1)
def _clients():
    return pd.read_parquet(PRED / "clients.parquet").set_index("id_client")


@st.cache_data(max_entries=1)
def client_directory() -> pd.DataFrame:
    """Card number, the internal client id the pipeline and HBase use (C000123), and the name, for all 999 clients.
    clients_xgb.csv holds the same per-client constants as the card-number export, one to one."""
    a = pd.read_csv(ROOT / "data" / "raw" / "clients_xgb.csv")
    b = _clients().reset_index()
    m = b.merge(a, on=["gender_f", "lat", "long", "dob"], suffixes=("", "_c"))
    return pd.DataFrame({"card": m["id_client"].astype(int), "c_id": m["id_client_c"],
                         "name": m["first"] + " " + m["last"]}).sort_values("name").reset_index(drop=True)


@st.cache_data(max_entries=20)
def _history(client: int) -> pd.DataFrame:
    return pd.read_parquet(PRED / "history.parquet", filters=[("id_client", "==", client)])


def score_all(x: list) -> dict:
    """{model key: (probability, contributions per feature)} for one feature row."""
    m, a = _models(), np.array([x], dtype="float64")
    return {"p_xgb": m.xgb(a), "p_keras": m.keras(a), "p_rf": m.rf(a)}


def cause_chart(contrib: np.ndarray, x: list) -> alt.Chart:
    d = pd.DataFrame({"Feature": list(FEATURES.values()), "push": contrib,
                      "Value": [f"{v:,.3f}" if v == v else "none" for v in x]})
    d = d.reindex(d["push"].abs().sort_values(ascending=False).index).head(6)
    d["Direction"] = np.where(d["push"] > 0, "Towards fraud", "Towards normal")
    return alt.Chart(d).mark_bar(cornerRadius=4, height=14).encode(
        x=alt.X("push:Q", title=None, axis=alt.Axis(labels=False, ticks=False, grid=False)),
        y=alt.Y("Feature:N", sort=None, title=None, axis=alt.Axis(labelLimit=220)),
        color=alt.Color("Direction:N", scale=alt.Scale(domain=["Towards fraud", "Towards normal"],
                                                        range=["#c2410c", "#0f766e"]), legend=None),
        tooltip=["Feature", "Value", alt.Tooltip("push:Q", title="Push", format="+.4f")]).properties(height=190)


def model_cards(scores: dict, thr: dict, x: list, label: int | None) -> None:
    cols = st.columns(3)
    for col, (key, name) in zip(cols, MODELS):
        score, cut = float(scores[key][0][0]), thr[key]
        alert = score >= cut
        with col.container(border=True):
            st.markdown(f"**{name}**")
            st.metric("Fraud probability", f"{score:.2%}")
            st.progress(min(score, 1.0))
            badges = ":red-badge[Alert]" if alert else ":green-badge[No alert]"
            if label is not None:
                badges += "  " + (":gray-badge[Correct]" if alert == (label == 1) else ":orange-badge[Wrong]")
            st.markdown(badges)
            st.caption(f"Alert from {cut:.1%}, the threshold that catches 90 % of the validation frauds")
            st.markdown("**Why:** the six features that pushed the most")
            st.altair_chart(cause_chart(scores[key][1][0], x), width="stretch")
            st.caption(f"Orange pushes towards fraud, green towards normal. {UNITS[key][0].upper() + UNITS[key][1:]}")


def prediction_page() -> None:
    st.title("Prediction")
    if not TABLE.exists() or not (PRED / "history.parquet").exists():
        st.info("Run experiments/real_data_models/prediction_table.py first", icon=":material/info:")
        return
    t, thr = _load(TABLE.stat().st_mtime)
    test_set_view(t, thr)
    st.caption("To make up a payment for a cardholder and score it, use *Simulate payments*")


def test_set_view(t: pd.DataFrame, thr: dict) -> None:
    st.caption("Pick one payment of the test period (321,186 payments from 4 Jun 2026, never seen in training) and see "
               "what each model says about it")

    with st.container(border=True):
        c1, c2, c3 = st.columns([1.5, 2, 2], vertical_alignment="bottom")
        truth = c1.segmented_control("Truth", ["All", "Fraud", "Not fraud"], default="All", key="pred_truth")
        holders = t.drop_duplicates("id_client").sort_values("cardholder")
        names = dict(zip(holders["id_client"].astype(int), holders["cardholder"].astype(str)))
        holder = c2.selectbox("Cardholder", [None] + list(names), key="pred_holder",  # card number kept as the key, shown masked
                              format_func=lambda c: "Any cardholder" if c is None else f"{names[c]} · •••• {str(c)[-4:]}")
        lo, hi = float(t["amount"].min()), float(t["amount"].max())
        amount = c3.slider("Amount (USD)", lo, min(hi, 3000.0), (lo, min(hi, 3000.0)), step=1.0, key="pred_amount",
                           help="The top end includes every larger amount")
    f = t
    if truth == "Fraud":
        f = f[f["label"] == 1]
    elif truth == "Not fraud":
        f = f[f["label"] == 0]
    if holder is not None:
        f = f[f["id_client"] == holder]
    f = f[(f["amount"] >= amount[0]) & ((f["amount"] <= amount[1]) | (amount[1] >= min(hi, 3000.0)))]
    if f.empty:
        st.warning("No payment matches these filters", icon=":material/filter_alt_off:")
        return

    # The list holds at most 2,000 payments. Frauds are 0.35 % of the set, so "the first 2,000 by date" was one day of
    # almost only normal payments (8 frauds). List every matching fraud and normal payments spread over the period instead.
    frauds = f[f["label"] == 1]
    normals = f[f["label"] == 0]
    normals = normals.sample(min(len(normals), 2000 - min(len(frauds), 1000)), random_state=7)
    listed = pd.concat([frauds.sample(min(len(frauds), 1000), random_state=7), normals]).sort_values("day")
    ids = listed["id_transaction"].tolist()
    if st.session_state.get("pred_id") not in ids:
        st.session_state["pred_id"] = ids[0]
    c1, c2 = st.columns([4, 1], vertical_alignment="bottom")
    if c2.button("Random payment", icon=":material/casino:", width="stretch"):
        st.session_state["pred_id"] = f["id_transaction"].sample(1).iloc[0]
    rows = f.set_index("id_transaction")
    shown = ids if st.session_state["pred_id"] in ids else ids + [st.session_state["pred_id"]]
    n_f, n_n = int(listed["label"].sum()), int((listed["label"] == 0).sum())
    c1.selectbox(f"Payment ({len(f):,} match: {len(frauds):,} fraud, {len(f) - len(frauds):,} not fraud. "
                 f"Listed: {n_f:,} fraud and {n_n:,} not fraud{', a sample across the period' if len(listed) < len(f) else ''})", shown,
                 key="pred_id", format_func=lambda i: f"{rows.at[i, 'day']:%d %b %Y} · {rows.at[i, 'cardholder']} · "
                                                      f"{rows.at[i, 'amount']:,.2f} USD · {rows.at[i, 'shop_type']} · "
                                                      f"{'FRAUD' if rows.at[i, 'label'] == 1 else 'not fraud'}")
    p = rows.loc[st.session_state["pred_id"]]

    with st.container(border=True):
        a, b, c, d = st.columns(4)
        a.metric("Amount", f"{p['amount']:,.2f} USD")
        b.metric("Day", f"{p['day']:%d %b %Y}", help=f"{int(p['hour']):02d} h")
        c.metric("Shop type", p["shop_type"].replace("_", " "))
        d.markdown("**Truth**  \n" + (":red-badge[Fraud]" if p["label"] == 1 else ":gray-badge[Not fraud]"))
        st.caption(f"{p['cardholder']} (card •••• {str(p['id_client'])[-4:]}) at {p['merchant']}, {p['city']}. "
                   f"Payment {st.session_state['pred_id']}")

    x = [float(p[k]) for k in FEATURES]
    model_cards(score_all(x), thr, x, int(p["label"]))
    feature_table(x)


def feature_table(x: list) -> None:
    st.subheader("The 24 features the models used")
    feats = pd.DataFrame({"Feature": list(FEATURES.values()), "Code": list(FEATURES), "Value": x})
    st.dataframe(feats, hide_index=True, width="stretch", height=35 * 25 + 3,
                 column_config={"Value": st.column_config.NumberColumn(format="%.3f")})
    st.caption("Computed from this card's earlier payments only, the same way the live scorer computes them. "
               "An empty value means there was no earlier payment to compare with")


def _network(number: str) -> str:
    return ("American Express" if number[:2] in ("34", "37") else "Visa" if number[0] == "4" else
            "Mastercard" if number[0] in "25" else "Discover" if number[0] == "6" else "Card")


def cardholder_card(c: pd.Series, hist: pd.DataFrame, ts: pd.Series) -> None:
    """The picked cardholder as a bank card (number masked to the last 4) beside their profile."""
    number = str(int(c.name))
    masked = "•••• " * 3 + number[-4:]
    name = f"{c['first']} {c['last']}".upper()
    since = pd.to_datetime(hist["ts"]).min()
    age = int((pd.Timestamp.now() - pd.Timestamp(c["dob"])).days // 365.25)
    frauds = int(hist["is_fraud"].sum())
    left, right = st.columns([2, 3], gap="large", vertical_alignment="center")
    with left:
        st.html(f"""
<div style="aspect-ratio:1.586;max-width:400px;border-radius:16px;padding:22px 24px;box-sizing:border-box;
            background:linear-gradient(135deg,#1f2937,#111827);color:#f3f4f6;font-family:inherit;
            box-shadow:0 8px 20px rgba(0,0,0,.18);display:flex;flex-direction:column;justify-content:space-between">
  <div style="display:flex;justify-content:space-between;align-items:center">
    <span style="font-size:13px;letter-spacing:.02em;color:#9ca3af">Credit card</span>
    <span style="font-size:14px;font-weight:600">{_network(number)}</span>
  </div>
  <div style="width:44px;height:32px;border-radius:6px;background:linear-gradient(135deg,#d4b46a,#a8874a)"></div>
  <div style="font-size:22px;letter-spacing:.12em;font-variant-numeric:tabular-nums">{masked}</div>
  <div style="display:flex;justify-content:space-between;align-items:end;font-size:13px">
    <div><div style="color:#9ca3af;font-size:11px">Cardholder</div>{name}</div>
    <div style="text-align:right"><div style="color:#9ca3af;font-size:11px">Since</div>{since:%m/%y}</div>
  </div>
</div>""")
    with right:
        st.markdown(f"**{c['first']} {c['last']}**  \n{c['job']} · lives in {c['city']}, {c['state']} "
                    f"({int(c['city_pop']):,} inhabitants)")
        a, b, cc = st.columns(3)
        a.metric("Age", f"{age}")
        b.metric("Payments so far", f"{len(hist):,}", help=f"{since:%d %b %Y} to {ts.max():%d %b %Y}")
        cc.metric("Fraud in the history", f"{frauds}")
        c_id = client_directory().set_index("card").at[int(c.name), "c_id"]
        st.markdown(f"Client id **{c_id}** · " + ("woman" if c["gender"] == "F" else "man") + f" · card ending {number[-4:]} · "
                    + (f":red-badge[{frauds} fraudulent payments in the history]" if frauds else
                       ":green-badge[No fraud in the history]"))


def new_payment_view(send=None) -> None:
    """send(client card number, payment fields) -> live answer; None hides the live button."""
    t, thr = _load(TABLE.stat().st_mtime)
    st.caption("Choose a cardholder, make up a payment for them, and see what each model says. The 24 features come from "
               "the cardholder's real payments before that moment. Nothing is saved")
    holders = t.drop_duplicates("id_client").sort_values("cardholder")
    names = dict(zip(holders["id_client"].astype(int), holders["cardholder"].astype(str)))
    client = st.selectbox("Cardholder", list(names), key="new_holder",  # the card number stays the key, only shown masked
                          format_func=lambda c: f"{names[c]} · •••• {str(c)[-4:]}")
    hist, static_row = _history(client), _clients().loc[client]
    static = explain.xf.static_from_row(static_row.to_dict())
    normal = hist[hist["is_fraud"] == 0]
    ts = pd.to_datetime(normal["ts"])
    dist = [explain.xf.haversine_km(static["lat"], static["long"], a, b) for a, b in zip(normal["merch_lat"], normal["merch_long"])]

    cardholder_card(static_row, hist, ts)
    left, right = st.columns([2, 3], gap="large")
    with left, st.form("new_payment", border=True):
        st.markdown("**The new payment**")
        cats = explain.xf.CATEGORIES
        usual_cat = normal["category"].mode().iloc[0]
        amount = st.number_input("Amount (USD)", 1.0, 30000.0, float(round(normal["amt"].median(), 2)), step=10.0)
        category = st.selectbox("Shop type", cats, index=cats.index(usual_cat), format_func=lambda c: c.replace("_", " "))
        now = pd.Timestamp.now().floor("15min")  # now: the live scorer only takes payments from its last 7 days
        c1, c2 = st.columns(2)
        day = c1.date_input("Day", now.date())
        moment = c2.time_input("Time", now.time(), step=900)
        c1, c2 = st.columns(2)
        lat = c1.number_input("Shop latitude", -90.0, 90.0, float(round(normal["merch_lat"].median(), 4)), format="%.4f")
        lon = c2.number_input("Shop longitude", -180.0, 180.0, float(round(normal["merch_long"].median(), 4)), format="%.4f")
        st.caption(f"Prefilled with this cardholder's usual values. Home: {static['lat']:.4f}, {static['long']:.4f}")
        sent = st.form_submit_button("Score this payment", type="primary", icon=":material/target:", width="stretch")

    with right, st.container(border=True):
        st.markdown(f"**{hist['cardholder'].iloc[0]}'s normal payments** ({len(normal):,}, {ts.min():%b %Y} to {ts.max():%b %Y}, "
                    f"home {hist['home_city'].iloc[0]})")
        a, b, c = st.columns(3)
        a.metric("Usual amount", f"{normal['amt'].median():,.2f} USD", help=f"Median. 9 in 10 are under {normal['amt'].quantile(0.9):,.2f} USD")
        b.metric("Usual distance", f"{np.median(dist):,.0f} km", help="Median distance between home and the shop")
        c.metric("Usual hours", f"{int(ts.dt.hour.quantile(0.1))}-{int(ts.dt.hour.quantile(0.9))} h",
                 help="8 in 10 payments fall between these hours")
        shares = normal["category"].value_counts(normalize=True).head(5)
        st.caption("Most used shop types: " + ", ".join(f"{k.replace('_', ' ')} {v:.0%}" for k, v in shares.items()))
        recent = normal.tail(6).iloc[::-1]
        st.dataframe(pd.DataFrame({"When": pd.to_datetime(recent["ts"]).dt.strftime("%d %b %Y %H:%M"),
                                   "Amount (USD)": recent["amt"], "Shop type": recent["category"].str.replace("_", " "),
                                   "Merchant": recent["merchant"]}), hide_index=True, width="stretch")

    if not sent and "new_result" not in st.session_state:
        return
    if sent:
        when = f"{day:%Y-%m-%d}T{moment:%H:%M}:00"
        x = [float(v) for v in explain.client_features(hist, static, when, amount, category, lat, lon)]
        st.session_state["new_result"] = {"client": client, "when": when, "amount": amount, "category": category, "x": x,
                                          "lat": lat, "lon": lon, "city": str(hist["home_city"].iloc[0])}
    r = st.session_state["new_result"]
    if r["client"] != client:
        return
    st.subheader(f"Scores for {r['amount']:,.2f} USD at a {r['category'].replace('_', ' ')} shop on "
                 f"{pd.Timestamp(r['when']):%d %b %Y at %H:%M}")
    st.altair_chart(alt.layer(
        alt.Chart(pd.DataFrame({"When": ts, "Amount": normal["amt"]})).mark_circle(size=18, color="#94a3b8", opacity=0.6)
        .encode(x=alt.X("When:T", title=None), y=alt.Y("Amount:Q", title="Amount (USD)", scale=alt.Scale(type="log")),
                tooltip=[alt.Tooltip("When:T", format="%d %b %Y %H:%M"), alt.Tooltip("Amount:Q", format=",.2f")]),
        alt.Chart(pd.DataFrame({"When": [pd.Timestamp(r["when"])], "Amount": [r["amount"]]}))
        .mark_point(size=160, shape="diamond", filled=True, color="#0f766e").encode(x="When:T", y="Amount:Q")),
        width="stretch")
    st.caption("Grey: the cardholder's normal payments. Green diamond: the new payment")
    offline = score_all(r["x"])
    model_cards(offline, thr, r["x"], None)
    if send is not None:
        with st.container(border=True):
            st.markdown("**Send it through the live pipeline**")
            st.caption("The same payment goes to Kafka with an id starting with SIM-; the live scorer (XGBoost) scores "
                       "it from the card's state in HBase and, if it alerts, stores the alert. Simulated payments are "
                       "left out of the performance pages")
            too_old = pd.Timestamp(r["when"]) < pd.Timestamp.now() - pd.Timedelta(days=6)
            if too_old:
                st.info("Pick a day in the last 6 days to send it live: the scorer drops payments more than 7 days "
                        "older than the newest one it has seen (its duplicate check)", icon=":material/schedule:")
            if st.button("Send through the live pipeline", icon=":material/send:", key="send_live", disabled=too_old):
                with st.spinner("Waiting for the live scorer (up to 45 s)"):
                    st.session_state["live_result"] = (r, send(client, r))
            if st.session_state.get("live_result", (None,))[0] is r:
                res = st.session_state["live_result"][1]
                if res is None:
                    st.warning("No answer from the live scorer within 45 s. Is it running? (Demo controls)")
                elif "rejected" in res:
                    st.error(f"The live scorer rejected it: {res['rejected']}", title="Rejected")
                else:
                    a, b, c = st.columns(3)
                    a.metric("Live score", f"{res['proba']:.2%}")
                    b.markdown("**Live decision**  \n" + (":red-badge[Alert stored]" if res["alert"] else ":green-badge[No alert]"))
                    c.metric("Offline XGBoost above", f"{float(offline['p_xgb'][0][0]):.2%}",
                             help="Same model; the two match when the card's live state holds the same earlier payments")
                    st.caption(f"Payment {res['id_transaction']}, model {res['model']}")
    feature_table(r["x"])
