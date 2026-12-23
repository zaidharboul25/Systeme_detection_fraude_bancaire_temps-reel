"""'Simulate payments' page: send one payment by hand, or run the automatic generator, and see the live scorer's answer.

Payments go to Kafka `transactions` (ids SIM-...); the scorer answers on `sim_results` (fraud_scorer.py).
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
import controls_page as controls  # noqa: E402
import data  # noqa: E402
import prediction_page  # noqa: E402

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")


@st.cache_resource
def producer():
    from kafka import KafkaProducer
    return KafkaProducer(bootstrap_servers=[BOOTSTRAP], key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode())


def results_consumer():
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=[BOOTSTRAP], enable_auto_commit=False, value_deserializer=lambda v: json.loads(v))
    tp = TopicPartition("sim_results", 0)
    c.assign([tp])
    return c, tp


def wait_for(id_transaction: str, start_offset: int, timeout_s: float = 45) -> dict | None:
    c, tp = results_consumer()
    c.seek(tp, start_offset)
    end = time.time() + timeout_s
    try:
        while time.time() < end:
            for msgs in c.poll(timeout_ms=1000).values():
                for m in msgs:
                    if m.value.get("id_transaction") == id_transaction:
                        return m.value
    finally:
        c.close()
    return None


def recent_results(n: int = 200) -> list[dict]:
    c, tp = results_consumer()
    try:
        last = c.end_offsets([tp])[tp]
        c.seek(tp, max(0, last - n))
        out = []
        while True:
            batch = c.poll(timeout_ms=1500)
            if not batch:
                return out
            out += [m.value for msgs in batch.values() for m in msgs]
            if out and len(out) >= min(n, last):
                return out
    finally:
        c.close()


@st.cache_data(max_entries=1)
def c_ids() -> dict:
    """Card number -> the C-id the live pipeline uses (clients_xgb.csv has the same per-client constants, one to one)."""
    d = prediction_page.client_directory()
    return dict(zip(d["card"], d["c_id"]))


def sim_results_for(c_id: str, n: int = 20000) -> list[dict]:
    """Simulated payments (SIM-) the live scorer answered for one client: sim_results is keyed by client id."""
    c, tp = results_consumer()
    try:
        last = c.end_offsets([tp])[tp]
        c.seek(tp, max(0, last - n))
        out = []
        while c.position(tp) < last:
            batch = c.poll(timeout_ms=1500)
            if not batch:
                break
            out += [m.value | {"_ts": m.timestamp} for msgs in batch.values() for m in msgs if m.key == c_id.encode()]
        return out
    finally:
        c.close()


def sim_payments(sims: list[dict], window_ms: int = 30_000) -> dict[str, dict]:
    """The sent payment (amount, shop, city...) of each SIM- result, read back from `transactions` around its send time."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=[BOOTSTRAP], enable_auto_commit=False, value_deserializer=lambda v: json.loads(v))
    try:
        tps = [TopicPartition("transactions", p) for p in c.partitions_for_topic("transactions") or ()]
        c.assign(tps)
        want, found = {s["id_transaction"] for s in sims}, {}
        for s in sorted(sims, key=lambda s: s["_ts"]):
            if s["id_transaction"] in found:
                continue
            start = c.offsets_for_times({tp: s["_ts"] - window_ms for tp in tps})
            ends = c.end_offsets(tps)
            for tp in tps:
                c.seek(tp, start[tp].offset if start[tp] else ends[tp])
            stop = time.time() + 6
            while s["id_transaction"] not in found and time.time() < stop:
                for msgs in c.poll(timeout_ms=500).values():
                    found |= {m.value["id_transaction"]: m.value for m in msgs if m.value.get("id_transaction") in want}
        return found
    finally:
        c.close()


def send_live(card: int, r: dict) -> dict | None:
    """The made-up payment as a Kafka message, at its own date and time, then the live scorer's answer."""
    cat = r["category"]
    p = {"id_transaction": "SIM-" + uuid.uuid4().hex[:20], "ts": r["when"], "id_client": c_ids()[card],
         "id_commercant": "M00001", "categorie": cat, "montant": round(float(r["amount"]), 2),
         "canal": "en_ligne" if cat.endswith("_net") else "carte_presente", "ville": r["city"], "pays": "US",
         "type_carte": "credit", "merch_lat": round(r["lat"], 6), "merch_long": round(r["lon"], 6), "simulated": True}
    c, tp = results_consumer()
    start = c.end_offsets([tp])[tp]
    c.close()
    producer().send("transactions", key=p["id_client"], value=p).get(timeout=10)
    return wait_for(p["id_transaction"], start)


def simulator_page() -> None:
    st.title("Simulate payments")
    manual, auto = st.tabs(["Make a payment", "Automatic generator"])

    with manual:
        prediction_page.new_payment_view(send=send_live)

    with auto:
        s = controls.status()  # the generator runs in fraud-spark, started through the control API
        running = bool(s and s["simulator"])
        c1, c2 = st.columns(2)
        rate = c1.slider("Payments per second", 0.5, 20.0, 2.0, 0.5, disabled=running)
        share = c2.slider("Share of fraud-like payments", 0.0, 1.0, 0.1, 0.05, disabled=running)
        b1, b2 = st.columns(2)
        if b1.button("Start", type="primary", icon=":material/play_arrow:", disabled=running, width="stretch"):
            controls.call("simulator/start", rate=rate, fraud_share=share)
            st.rerun()
        if b2.button("Stop", icon=":material/stop:", disabled=not running, width="stretch"):
            controls.call("simulator/stop")
            st.rerun()
        st.markdown(":green-badge[:material/circle: Running]" if running else ":gray-badge[Stopped]")
        st.button("Refresh results", icon=":material/refresh:")
        res = [r for r in recent_results() if "proba" in r]
        if res:
            df = pd.DataFrame(res)
            k = st.columns(3)
            k[0].metric("Last simulated payments", len(df))
            k[1].metric("Alerts", int(df["alert"].sum()))
            k[2].metric("High risk", int((df["severity"] == "high").sum()))
            st.dataframe(df[["id_transaction", "proba", "alert", "severity", "model"]].iloc[::-1].head(50),
                         hide_index=True, width="stretch",
                         column_config={"proba": st.column_config.NumberColumn("Score", format="%.3f")})
