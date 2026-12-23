"""Train the XGBoost model the live scorer uses (fraud_scorer.py --model xgb).

All 999 Kaggle cardholders, dates shifted like the pipeline sample (to_pipeline_schema.py), features from
streaming/xgb_features.py run payment by payment (the scorer's own code, so training and serving match).
Split by day, same rule as the pipeline: train before the validation days, validation = the pipeline's 15 %
validation days, test = from 2026-06-04 (never used for any choice). Thresholds: validation recall 0.90 (alert)
and 0.80 (high), the rule the Random Forest used. Writes models/xgb/{model.json, metadata.json, calibration.json}.

.venv/Scripts/python train_xgb_live.py
"""

import json
import sys
from pathlib import Path

# XGBoost 2.1.4, the version the Spark image runs (its Python 3.8 has no 3.x wheel); models from 3.x score differently there
sys.path.insert(0, str(Path(__file__).resolve().parent / ".xgb21"))
import time
from pathlib import Path

import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.metrics import average_precision_score, precision_recall_curve

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "streaming"))
import xgb_features as xf  # noqa: E402
from to_pipeline_schema import KAGGLE, TEST_START, split_shift, static_table  # noqa: E402

KIND = sys.argv[1] if len(sys.argv) > 1 else "xgb"  # xgb, or rf24: a Random Forest on the same 24 features
OUT = ROOT / "models" / KIND
BANDS = [0.0, 0.05, 0.1, 0.2, 0.3, 0.5, 0.7, 0.9]  # calibration band lower bounds (model score)


def build(paths=KAGGLE) -> pd.DataFrame:
    d = pd.concat([pd.read_csv(p, index_col=0) for p in paths], ignore_index=True)
    d["ts"] = pd.to_datetime(d["trans_date_trans_time"])
    d = d.sort_values(["ts", "trans_num"], kind="stable").reset_index(drop=True)
    shift = split_shift(sorted(d["ts"].dt.normalize().unique())) if paths is KAGGLE else pd.Timedelta(days=2089)
    assert shift.days == 2089, shift  # the pipeline sample's shift: same calendar for training and live
    d["ts"] = d["ts"] + shift
    d["id_client"] = d["cc_num"]  # the pipeline keys clients on cc_num too
    statics = {c: xf.static_from_row({**row, "dob": row["dob"]}) for c, row in
               static_table(d, shift).reset_index().set_index("id_client").to_dict("index").items()}
    states, rows = {}, []
    t0 = time.time()
    for client, ts, amt, cat, mlat, mlon in zip(d["id_client"], d["ts"].dt.strftime("%Y-%m-%dT%H:%M:%S"), d["amt"],
                                                 d["category"], d["merch_lat"], d["merch_long"]):
        st, state = statics[client], states.setdefault(client, xf.empty_state())
        rows.append(xf.features(state, st, ts, amt, cat, mlat, mlon))
        xf.update(state, st, ts, amt, cat, mlat, mlon)
    print(f"features for {len(rows):,} payments in {time.time() - t0:.0f} s")
    f = pd.DataFrame(rows, columns=xf.FEATURES)
    f["label"], f["day"], f["id_transaction"] = d["is_fraud"].to_numpy(), d["ts"].dt.normalize(), d["trans_num"]
    return f


def recall_threshold(y, p, target: float) -> float:
    prec, rec, thr = precision_recall_curve(y, p)
    return float(thr[np.where(rec[:-1] >= target)[0].max()])  # highest threshold that still reaches the recall


def summary(y, p, thr) -> dict:
    pred = p >= thr
    tp, fp = int((pred & (y == 1)).sum()), int((pred & (y == 0)).sum())
    return {"auc_pr": float(average_precision_score(y, p)), "recall": tp / int(y.sum()), "precision": tp / max(tp + fp, 1),
            "alerts_per_1000": 1000 * (tp + fp) / len(y), "tp": tp, "fp": fp, "rows": int(len(y)), "frauds": int(y.sum())}


def main() -> None:
    f = build()
    days = sorted(f["day"].unique())
    val_start = pd.Timestamp(days[round(len(days) * 0.70)])
    assert pd.Timestamp(days[round(len(days) * 0.70) + round(len(days) * 0.15)]) == TEST_START
    train, val, test = f[f.day < val_start], f[(f.day >= val_start) & (f.day < TEST_START)], f[f.day >= TEST_START]
    if KIND == "rf24":  # random forest: 300 independent deep trees on bootstrap-like samples, averaged (no boosting)
        model = xgb.XGBRFClassifier(n_estimators=300, max_depth=16, subsample=0.632, colsample_bynode=0.3,
                                    tree_method="hist", n_jobs=-1, random_state=7)
    else:
        model = xgb.XGBClassifier(n_estimators=400, learning_rate=0.08, max_depth=6, subsample=0.9, colsample_bytree=0.9,
                                  tree_method="hist", n_jobs=-1, random_state=7)  # experiment's settings (compare.py)
    t0 = time.time()
    model.fit(train[xf.FEATURES], train["label"])
    print(f"trained on {len(train):,} payments ({int(train.label.sum())} frauds) in {time.time() - t0:.0f} s")
    pv, pt = model.predict_proba(val[xf.FEATURES])[:, 1], model.predict_proba(test[xf.FEATURES])[:, 1]
    thr, high = recall_threshold(val["label"], pv, 0.90), recall_threshold(val["label"], pv, 0.80)

    bands = []
    for lo, hi in zip(BANDS, BANDS[1:] + [1.01]):
        m = (pv >= lo) & (pv < hi)
        bands.append({"from": lo, "payments": int(m.sum()), "frauds": int(val["label"][m].sum()),
                      "fraud_rate": round(float(val["label"][m].mean()), 3) if m.any() else 0.0})

    OUT.mkdir(parents=True, exist_ok=True)
    model.get_booster().save_model(OUT / "model.json")
    meta = {"model": f"{'Random Forest (XGBoost RF mode, 300 trees)' if KIND == 'rf24' else 'XGBoost'} (models/{KIND}/model.json)", "xgboost_version": xgb.__version__, "features": xf.FEATURES, "threshold": thr, "high_severity_threshold": high,
            "train_days": [str(days[0].date()), str((val_start - pd.Timedelta(days=1)).date())],
            "validation_days": [str(val_start.date()), str((TEST_START - pd.Timedelta(days=1)).date())],
            "train_rows": int(len(train)), "validation": summary(val["label"].to_numpy(), pv, thr),
            "test_all_999_clients": summary(test["label"].to_numpy(), pt, thr), "threshold_rule": "validation recall 0.90 / 0.80"}
    (OUT / "metadata.json").write_text(json.dumps(meta, indent=2))
    (OUT / "calibration.json").write_text(json.dumps({"source": "fraud rate per score band on the validation days, all 999 clients", "bands": bands}, indent=2))
    print(json.dumps({k: meta[k] for k in ("threshold", "high_severity_threshold", "validation", "test_all_999_clients")}, indent=1))
    print(json.dumps(bands))


if __name__ == "__main__":
    main()
