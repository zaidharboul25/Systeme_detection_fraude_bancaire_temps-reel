"""'Demo controls' page: buttons for the scorer, the test-period replay, the simulator and the reset (api/control.py)."""

from __future__ import annotations

import os
import time

import httpx
import streamlit as st

API = os.environ.get("API_URL", "http://localhost:8000")
# The live scorer runs XGBoost. The archived models (rf, rf24 under models/) stay on disk but are not offered here;
# the Random Forest of the comparison is the Spark MLlib one, scored offline on the same test set
NAMES = {"xgb": "XGBoost"}


def call(path: str, **params) -> dict | None:
    try:
        r = httpx.post(f"{API}/api/control/{path}", params=params, timeout=90)
    except httpx.HTTPError as exc:
        st.error(f"The control service is not answering ({type(exc).__name__}).")
        return None
    if r.status_code >= 400:
        st.error(r.json().get("detail", r.text))
        return None
    return r.json()


def status() -> dict | None:
    try:
        return httpx.get(f"{API}/api/control/status", timeout=30).json()
    except httpx.HTTPError:
        return None


def state(on: bool) -> str:
    return ":green-badge[:material/circle: Running]" if on else ":gray-badge[Stopped]"


def container_badge(state: str) -> str:
    return {"healthy": ":green-badge[Running]", "running": ":green-badge[Running]", "starting": ":orange-badge[Starting]",
            "unhealthy": ":red-badge[Unhealthy]", "missing": ":gray-badge[Not created]"}.get(state, ":gray-badge[Stopped]")


@st.fragment(run_every=5)
def live_status() -> None:
    s = status()
    if s is None:
        st.warning("The control service (API container) is not answering yet. It starts with the stack.")
        return
    cols = st.columns(4)
    cols[0].markdown(f"**Live scorer**  \n{state(s['scorer'])}  \n{NAMES.get(s['model'], s['model'])}")
    cols[1].markdown(f"**Test-period replay**  \n{state(s['replay'])}")
    cols[2].markdown(f"**Simulator**  \n{state(s['simulator'])}")
    r = s["reset"]
    reset_text = (f":orange-badge[Running, {int(time.time() - r['started']) // 60} min]" if r["running"]
                  else (":green-badge[Done]" if r["exit"] == 0
                        else (f":red-badge[Failed: {r['exit']}]" if r["exit"] not in (None, 0) else ":gray-badge[Not run]")))
    cols[3].markdown(f"**Reset**  \n{reset_text}")
    with st.expander("Recent log lines"):
        for name, lines in s["logs"].items():
            if lines:
                st.caption(name)
                st.code("\n".join(lines), language=None)


def controls_page() -> None:
    st.title("Demo controls")
    st.caption("Everything the demo needs, without a terminal. The buttons run fixed commands inside the cluster")
    live_status()

    with st.container(border=True):
        st.subheader("Live scorer")
        c1, c2, c3 = st.columns([2, 1, 1], vertical_alignment="bottom")
        c1.markdown("Model: **XGBoost**, 24 per-client features")
        if c2.button("Start", type="primary", icon=":material/play_arrow:", width="stretch"):
            if call("scorer/start", model="xgb"):
                st.toast("Scorer starting with XGBoost (about 30 s)")
        if c3.button("Stop", icon=":material/stop:", width="stretch", key="stop_scorer"):
            call("scorer/stop")
        st.caption("Restarting keeps the alerts already stored. For a clean run, reset first")

    with st.container(border=True):
        st.subheader("Test-period replay")
        c1, c2, c3 = st.columns([2, 1, 1], vertical_alignment="bottom")
        rate = c1.select_slider("Payments per second", [50, 100, 200, 400], value=200)
        if c2.button("Start", type="primary", icon=":material/play_arrow:", width="stretch", key="start_replay"):
            call("replay/start", rate=rate)
        if c3.button("Stop", icon=":material/stop:", width="stretch", key="stop_replay"):
            call("replay/stop")
        st.caption("Streams the real Kaggle payments from 4 Jun to 20 Sep 2026 (321,186 payments) into the live model")

    with st.container(border=True):
        st.subheader("Hive and Pig")
        st.caption("The warehouse (Hive) and the cleaning job (Pig) stay stopped to leave memory for the live path. "
                   "Start Hive for live queries on Payment statistics; Batch jobs starts what it needs by itself. "
                   "Each takes about 1 GB: stop them again during a replay")
        state_now = (status() or {}).get("containers", {})
        for name, label in (("hive", "Hive server"), ("pig", "Pig")):
            c1, c2, c3 = st.columns([2, 1, 1], vertical_alignment="center")
            c1.markdown(f"**{label}**  " + container_badge(state_now.get(f"fraud-{name}", "unknown")))
            if c2.button("Start", key=f"start_{name}", icon=":material/play_arrow:", width="stretch"):
                if call(f"container/{name}/start"):
                    st.toast(f"{label} starting (about a minute before it answers)")
            if c3.button("Stop", key=f"stop_{name}", icon=":material/stop:", width="stretch"):
                call(f"container/{name}/stop")

    with st.container(border=True):
        st.subheader("Reset the live state")
        st.caption("Clears all alerts, rebuilds every client profile from history before 4 Jun 2026, then restarts the "
                   "scorer. Takes about 7 minutes. Needed before a replay if payments were already scored.")
        sure = st.checkbox("I understand this clears all alerts")
        if st.button("Reset", icon=":material/restart_alt:", disabled=not sure):
            if call("reset", confirm=True):
                st.toast("Reset started")
