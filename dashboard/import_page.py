"""'Import a dataset' page: upload labelled payments for existing clients, stream them through Kafka to the live
scorer, and score the model on that file (confusion matrix, precision, recall, F1, AUC-PR, alerts per 1,000).

Rows are sent like simulated payments (ids SIM-IMP-..., "simulated": true), so they never enter the main metrics;
the scorer answers each one on Kafka `sim_results`. Timestamps move forward by whole weeks so the last payment lands
just before now: hour and weekday stay as in the file, and every client's payments stay in time order.
"""

from __future__ import annotations

import csv
import io
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

import controls_page as controls
import data
import simulator as sim

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "data" / "samples" / "import_sample.csv"
REQUIRED = ["ts", "id_client", "categorie", "montant", "ville", "is_fraud"]
OPTIONAL = {"id_commercant": "M00001", "canal": "carte_presente", "pays": "US", "type_carte": "credit"}
CATEGORIES = {"entertainment", "food_dining", "gas_transport", "grocery_net", "grocery_pos", "health_fitness", "home",
              "kids_pets", "misc_net", "misc_pos", "personal_care", "shopping_net", "shopping_pos", "travel"}
MAX_ROWS = 20_000


@st.cache_data
def known_clients() -> set[str]:
    with (ROOT / "data" / "raw" / "clients_xgb.csv").open(encoding="utf-8") as f:
        return {r["id_client"] for r in csv.DictReader(f)}


def validate(raw: bytes) -> tuple[pd.DataFrame | None, list[str]]:
    """The file as a frame ready to send, or the list of problems (each one a plain sentence)."""
    try:
        df = pd.read_csv(io.BytesIO(raw), dtype=str)
    except Exception as exc:
        return None, [f"The file is not a readable CSV ({type(exc).__name__})"]
    missing = [c for c in REQUIRED if c not in df.columns]
    if missing:
        return None, [f"Missing columns: {', '.join(missing)}. Expected the columns of the sample file"]
    problems = []
    if not 0 < len(df) <= MAX_ROWS:
        problems.append(f"The file has {len(df):,} rows; between 1 and {MAX_ROWS:,} are accepted")
    df["ts_parsed"] = pd.to_datetime(df["ts"], errors="coerce")
    df["amount"] = pd.to_numeric(df["montant"], errors="coerce")
    checks = [
        (df["ts_parsed"].isna(), "a time that cannot be read (expected 2026-09-05T14:03:00)"),
        (df["amount"].isna() | (df["amount"] <= 0), "an amount that is not a positive number"),
        (~df["is_fraud"].isin(["0", "1"]), "an is_fraud value other than 0 or 1"),
        (~df["categorie"].isin(CATEGORIES), "an unknown shop type"),
        (~df["id_client"].isin(known_clients()), "a client number that is not one of the 999 known clients"),
    ]
    for bad, what in checks:
        if bad.any():
            first = ", ".join(str(i + 2) for i in df.index[bad][:5])
            problems.append(f"{int(bad.sum()):,} rows have {what} (lines {first})")
    if problems:
        return None, problems
    for col, default in OPTIONAL.items():
        df[col] = df[col].fillna(default) if col in df.columns else default
    return df.sort_values("ts_parsed", kind="stable").reset_index(drop=True), []


def to_messages(df: pd.DataFrame) -> list[dict]:
    weeks = max(0, (datetime.now() - timedelta(minutes=1) - df["ts_parsed"].max()) // timedelta(weeks=1))
    shift, run = timedelta(weeks=weeks), uuid.uuid4().hex[:6]
    msgs = []
    for i, r in df.iterrows():
        m = {"id_transaction": f"SIM-IMP-{run}-{i}", "ts": (r["ts_parsed"] + shift).strftime("%Y-%m-%dT%H:%M:%S"),
             "id_client": r["id_client"], "id_commercant": r["id_commercant"], "categorie": r["categorie"],
             "montant": round(float(r["amount"]), 2), "canal": r["canal"], "ville": r["ville"], "pays": r["pays"],
             "type_carte": r["type_carte"], "simulated": True}
        for k in ("merch_lat", "merch_long"):
            if k in df.columns and pd.notna(r[k]):
                m[k] = float(r[k])
        msgs.append(m)
    return msgs


def send_and_collect(msgs: list[dict], progress) -> dict[str, dict]:
    """Sends every message, then reads the scorer's answers on sim_results until all came back or it times out."""
    c, tp = sim.results_consumer()
    start = c.end_offsets([tp])[tp]
    p = sim.producer()
    for m in msgs:
        p.send("transactions", key=m["id_client"], value=m)
    p.flush()
    want, got = {m["id_transaction"] for m in msgs}, {}
    c.seek(tp, start)
    end = time.time() + 120 + len(msgs) / 20
    last_new = time.time()
    try:
        while len(got) < len(want) and time.time() < end and time.time() - last_new < 90:
            for batch in c.poll(timeout_ms=1000).values():
                for r in batch:
                    if r.value.get("id_transaction") in want:
                        got[r.value["id_transaction"]] = r.value
                        last_new = time.time()
            progress.progress(len(got) / len(want), text=f"Scored {len(got):,} of {len(want):,} payments")
    finally:
        c.close()
    return got


def evaluate(df: pd.DataFrame, msgs: list[dict], got: dict[str, dict]) -> dict:
    rows = []
    for m, label in zip(msgs, df["is_fraud"].astype(int)):
        r = got.get(m["id_transaction"])
        rows.append({"id": m["id_transaction"], "label": label, "proba": None if not r or r.get("rejected") else r["proba"],
                     "alert": bool(r and r.get("alert")), "answered": r is not None, "rejected": bool(r and r.get("rejected"))})
    res = pd.DataFrame(rows)
    scored = res[res["proba"].notna()]
    tp = int((scored.alert & (scored.label == 1)).sum())
    fp = int((scored.alert & (scored.label == 0)).sum())
    fn = int((~scored.alert & (scored.label == 1)).sum())
    tn = int((~scored.alert & (scored.label == 0)).sum())
    ranked = scored.sort_values("proba", ascending=False)
    hits = ranked["label"].cumsum()
    precision_at = hits / range(1, len(ranked) + 1)
    pos = int(ranked["label"].sum())
    auc_pr = float((precision_at[ranked["label"] == 1]).sum() / pos) if pos else None  # average precision
    precision = tp / (tp + fp) if tp + fp else None
    recall = tp / (tp + fn) if tp + fn else None
    f1 = 2 * precision * recall / (precision + recall) if precision and recall else None
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": precision, "recall": recall, "f1": f1,
            "auc_pr": auc_pr, "per_1000": 1000 * (tp + fp) / len(scored) if len(scored) else None,
            "scored": len(scored), "rejected": int(res.rejected.sum()), "missing": int((~res.answered).sum()),
            "frame": res, "model": next((r.get("model") for r in got.values() if r.get("model")), "?")}


def confusion_chart(e: dict) -> alt.Chart:
    cells = pd.DataFrame([
        {"Truth": "Fraud", "Model": "Alert", "n": e["tp"], "kind": "Caught fraud"},
        {"Truth": "Fraud", "Model": "No alert", "n": e["fn"], "kind": "Missed fraud"},
        {"Truth": "Normal", "Model": "Alert", "n": e["fp"], "kind": "False alarm"},
        {"Truth": "Normal", "Model": "No alert", "n": e["tn"], "kind": "Correctly left alone"},
    ])
    colours = alt.Scale(domain=["Caught fraud", "Missed fraud", "False alarm", "Correctly left alone"],
                        range=["#0f766e", "#c2410c", "#b45309", "#94a3b8"])
    base = alt.Chart(cells).encode(x=alt.X("Model:N", title="Model said", sort=["Alert", "No alert"], axis=alt.Axis(labelAngle=0)),
                                   y=alt.Y("Truth:N", title="Truth", sort=["Fraud", "Normal"]))
    boxes = base.mark_rect(cornerRadius=8, opacity=0.9, stroke="white", strokeWidth=4).encode(
        color=alt.Color("kind:N", scale=colours, legend=None), tooltip=["kind", alt.Tooltip("n:Q", format=",")])
    text = base.mark_text(fontSize=26, fontWeight=500, color="white").encode(text=alt.Text("n:Q", format=","))
    kind = base.mark_text(fontSize=12, dy=24, color="white").encode(text="kind:N")
    return (boxes + text + kind).properties(height=300)


def pct(v: float | None) -> str:
    return "-" if v is None else f"{v:.1%}"


def import_page() -> None:
    st.title("Import a dataset")
    st.caption("Send your own labelled payments through the live pipeline and see how the model does on them. "
               "Imported payments are marked as simulated, so the main figures are not affected")

    with st.container(border=True):
        left, right = st.columns([3, 2], vertical_alignment="center")
        upload = left.file_uploader("Payments file (CSV)", type="csv",
                                    help="One row per payment: ts, id_client, categorie, montant, ville, is_fraud; "
                                         "optional id_commercant, canal, pays, type_carte, merch_lat, merch_long")
        use_sample = right.toggle("Use the sample file instead", value=upload is None, disabled=not SAMPLE.exists())
        right.caption("Sample: a real week of the test period, 5 to 11 Sep 2026, 3,038 payments of 92 clients, 56 frauds")
        if SAMPLE.exists():
            right.download_button("Download the sample", SAMPLE.read_bytes(), "import_sample.csv", icon=":material/download:")

    raw = SAMPLE.read_bytes() if use_sample and SAMPLE.exists() else (upload.getvalue() if upload else None)
    if raw is None:
        st.info("Choose a file to start", icon=":material/upload_file:")
        return
    df, problems = validate(raw)
    if problems:
        st.error("\n".join(f"- {p}" for p in problems), title="The file cannot be sent", icon=":material/error:")
        return

    s = controls.status()
    model = controls.NAMES.get(m := (s["model"] if s else data.active_model()), m)
    frauds = int((df["is_fraud"] == "1").sum())
    with st.container(horizontal=True, vertical_alignment="center"):
        st.markdown(f"**{len(df):,} payments** · {frauds:,} frauds · {df['id_client'].nunique():,} clients · "
                    f"{df['ts_parsed'].min():%d %b} to {df['ts_parsed'].max():%d %b %Y} · live model: **{model}**")
        go = st.button("Send and evaluate", type="primary", icon=":material/send:",
                       disabled=bool(s and not s["scorer"]),
                       help="Start the live scorer on the Demo controls page first" if s and not s["scorer"] else None)
    if go:
        msgs = to_messages(df)
        got = send_and_collect(msgs, st.progress(0.0, text="Sending"))
        st.session_state["import_eval"] = evaluate(df, msgs, got)

    e = st.session_state.get("import_eval")
    if not e:
        return
    st.subheader(f"Results for {controls.NAMES.get(e['model'], e['model'])}")
    with st.container(horizontal=True):
        st.metric("Frauds caught", f"{e['tp']} of {e['tp'] + e['fn']}", border=True)
        st.metric("Precision", pct(e["precision"]), border=True, help="Share of alerts that were real fraud")
        st.metric("Recall", pct(e["recall"]), border=True, help="Share of frauds that raised an alert")
        st.metric("F1", "-" if e["f1"] is None else f"{e['f1']:.3f}", border=True)
        st.metric("AUC-PR", "-" if e["auc_pr"] is None else f"{e['auc_pr']:.3f}", border=True,
                  help="Average precision over every threshold, from the model's raw scores")
        st.metric("Alerts per 1,000", "-" if e["per_1000"] is None else f"{e['per_1000']:.1f}", border=True)
    left, right = st.columns([3, 2])
    with left.container(border=True):
        st.markdown("**Confusion matrix**")
        st.altair_chart(confusion_chart(e), width="stretch")
    with right.container(border=True):
        st.markdown("**What happened to each payment**")
        st.table(pd.DataFrame({"Payments": [e["scored"], e["rejected"], e["missing"]]},
                              index=["Scored", "Rejected by the pipeline", "No answer in time"]))
        st.caption("Rejected payments failed a pipeline check (for example a duplicate). Payments without an answer "
                   "were not scored within the wait time; send the file again once the scorer has caught up")
        missed = e["frame"][(e["frame"].label == 1) & ~e["frame"].alert & e["frame"].proba.notna()]
        if len(missed):
            st.markdown(f"**{len(missed)} missed frauds**, lowest scores first")
            st.dataframe(missed.sort_values("proba")[["id", "proba"]].rename(columns={"id": "Payment", "proba": "Score"}),
                         hide_index=True, height=180, width="stretch")
