"""'Model comparison' page: Random Forest (Spark MLlib) vs XGBoost, trained on the same days with the same 24 features,
thresholds set by the same rule, scored on the exact same test set (experiments/real_data_models/same_test_set.py).
Then the proof that the live pipeline gives the offline scores (eval_live.py), and the Keras check on the same split.
"""

from __future__ import annotations

import json
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

from import_page import confusion_chart

ROOT = Path(__file__).resolve().parents[1]
EXP = ROOT / "experiments" / "real_data_models"
EVAL = ROOT / "data" / "eval"
MODELS = ("Random Forest", "XGBoost")


@st.cache_data(max_entries=2)
def _load(mtime: float):  # mtime in the key: a rerun of same_test_set.py shows at once
    return json.loads((EXP / "same_test_set.json").read_text()), pd.read_csv(EXP / "same_test_set_scores.csv.gz")


def shared():
    res, scores = EXP / "same_test_set.json", EXP / "same_test_set_scores.csv.gz"
    if not res.exists() or not scores.exists():
        return None, None
    return _load(res.stat().st_mtime)


def pr_curve(d: pd.DataFrame, model: str) -> pd.DataFrame:
    """Precision and recall at every score cut-off (no scikit-learn in the dashboard image)."""
    s = d.sort_values(model, ascending=False)
    tp = s["is_fraud"].cumsum()
    k = pd.Series(range(1, len(s) + 1), index=s.index)
    out = pd.DataFrame({"Recall": tp / s["is_fraud"].sum(), "Precision": tp / k}).iloc[::50]
    out["Model"] = model
    return out


def compare_page() -> None:
    st.title("Model comparison")
    res, scores = shared()
    if res is None:
        st.info("The Spark MLlib Random Forest is not scored yet: run experiments/real_data_models/same_test_set.py "
                "(export, the Spark job, then score)", icon=":material/info:")
        return
    setup = res["_setup"]
    st.caption(f"Both models learned from the same {setup['train_rows']:,} payments with the same 24 features, had their "
               f"alert threshold set by the same rule on the same validation days, and are scored here on the exact same "
               f"{setup['test_rows']:,} test payments (every payment from 4 Jun 2026, 999 cardholders), never seen in training")

    cols = st.columns(2)
    for col, m in zip(cols, MODELS):
        r = res[m]
        with col.container(border=True):
            st.markdown(f"**{m}**")
            a, b, c = st.columns(3)
            a.metric("AUC-PR", f"{r['auc_pr']:.3f}")
            b.metric("Frauds caught", f"{r['recall']:.1%}", help=f"{r['tp']:,} of {r['frauds']:,}")
            c.metric("Alerts that were fraud", f"{r['precision']:.1%}")
            a.metric("F1", f"{r['f1']:.3f}")
            b.metric("Alerts per 1,000", f"{r['alerts_per_1000']:.1f}")
            c.metric("Alerts raised", f"{r['tp'] + r['fp']:,}")
            st.altair_chart(confusion_chart({"tp": r["tp"], "fn": r["frauds"] - r["tp"], "fp": r["fp"],
                                             "tn": r["rows"] - r["frauds"] - r["fp"]}).properties(height=220),
                            width="stretch")
    rf, xg = res["Random Forest"], res["XGBoost"]
    st.success(f"On the same {setup['test_rows']:,} payments and the same {rf['frauds']:,} frauds, XGBoost catches "
               f"{xg['tp']:,} frauds with {xg['fp']:,} false alarms; the Random Forest catches {rf['tp']:,} with "
               f"{rf['fp']:,} false alarms", title="What changes for an analyst")

    st.subheader("Precision and recall at every threshold")
    curve = pd.concat(pr_curve(scores, m) for m in MODELS)
    st.altair_chart(alt.Chart(curve).mark_line(strokeWidth=2).encode(
        x=alt.X("Recall", scale=alt.Scale(domain=[0, 1]), title="Share of frauds caught"),
        y=alt.Y("Precision", scale=alt.Scale(domain=[0, 1]), title="Share of alerts that are fraud"),
        color=alt.Color("Model", legend=alt.Legend(orient="bottom"), scale=alt.Scale(range=["#94a3b8", "#0f766e"]))),
        width="stretch")
    st.caption("A curve further up and to the right is better: more fraud caught for the same number of false alarms. "
               "The area under it is the AUC-PR above")

    live = EVAL / "live_metrics_xgb.json"
    if live.exists():
        lv = json.loads(live.read_text())
        chk = lv.get("live_vs_offline") or {}
        st.subheader("The live pipeline gives the same scores")
        st.markdown(f"The same test period was replayed through Kafka into the live scorer running XGBoost: "
                    f"**{lv['payments']:,} payments scored**, {lv['unscored']:,} missing, AUC-PR **{lv['auc_pr']:.3f}**, "
                    f"{lv['tp']:,} frauds caught, {lv['fp']:,} false alarms"
                    + (f". Largest difference between a live and an offline score: {chk['max_abs_diff']:.0e}" if chk else ""))

    keras_res, keras_imp = EXP / "keras_results.json", EXP / "keras_results_improved.json"
    if keras_res.exists():
        k = json.loads(keras_res.read_text())
        ki = json.loads(keras_imp.read_text()) if keras_imp.exists() else None
        st.subheader("Neural network check: Keras")
        rows = [{"Model": m, **res[m]} for m in MODELS] + [{"Model": "Keras MLP (plain)", **k["test"]}]
        if ki:
            rows.append({"Model": "Keras MLP (improved, used by the Prediction page)", **ki["test"]})
        t = pd.DataFrame(rows)
        st.dataframe(t[["Model", "auc_pr", "precision", "recall", "f1", "alerts_per_1000"]].rename(columns={
            "auc_pr": "AUC-PR", "precision": "Precision", "recall": "Recall", "f1": "F1", "alerts_per_1000": "Alerts per 1,000"}),
            hide_index=True, width="stretch",
            column_config={c: st.column_config.NumberColumn(format="%.3f") for c in ("AUC-PR", "Precision", "Recall", "F1")}
            | {"Alerts per 1,000": st.column_config.NumberColumn(format="%.2f")})
        st.caption(f"Same features, days and threshold rule. Plain Keras: {k['model']}, {k['epochs_run']} epochs in "
                   f"{k['train_seconds']} s."
                   + (f" Improved Keras: {ki['model']}, {ki['epochs_run']} epochs." if ki else "")
                   + " Offline only: the Spark image has no TensorFlow")
    st.caption(f"Random Forest: {setup['random_forest']}, trained in {rf.get('train_seconds', '?')} s. "
               f"XGBoost: {setup['xgboost']}. Threshold rule for every model: the highest score that still catches 90 % "
               "of the validation frauds")
