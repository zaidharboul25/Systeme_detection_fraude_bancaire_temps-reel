"""Train RF, HistGradientBoosting, XGBoost, LightGBM on the time-based train split; tune the threshold on
validation (max F1); score test once. Adds Spark GBT from its score file. Writes results.json."""

import json
import time
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier

from common import FEATURES, best_f1_threshold, scores

HERE = Path(__file__).resolve().parent
f = pd.read_parquet(HERE / "data" / "features.parquet")
tr, va, te = (f[f.split == s] for s in ("train", "val", "test"))
X = {k: v[FEATURES] for k, v in (("tr", tr), ("va", va), ("te", te))}
y = {k: v["label"].to_numpy() for k, v in (("tr", tr), ("va", va), ("te", te))}

MODELS = {
    "Random Forest (sklearn)": lambda: RandomForestClassifier(n_estimators=300, min_samples_leaf=5, max_features="sqrt",
                                                              n_jobs=-1, random_state=7),
    "HistGradientBoosting (sklearn)": lambda: HistGradientBoostingClassifier(max_iter=300, learning_rate=0.05,
                                                                             # without l2 the validation AUC-PR drifted from 0.88 to 0.47
                                                                             max_leaf_nodes=31, categorical_features=[5], l2_regularization=1.0,
                                                                             early_stopping=False, random_state=7),
    "XGBoost": lambda: xgb.XGBClassifier(n_estimators=400, learning_rate=0.08, max_depth=6, subsample=0.9,
                                         colsample_bytree=0.9, tree_method="hist", n_jobs=-1, random_state=7),
    "LightGBM": lambda: lgb.LGBMClassifier(n_estimators=400, learning_rate=0.05, num_leaves=31, subsample=0.9,
                                           subsample_freq=1, colsample_bytree=0.9, reg_lambda=1.0,  # without it val AUC-PR fell to 0.6 on the full data
                                           n_jobs=-1, random_state=7, verbose=-1),
}
NEEDS_FILL = {"Random Forest (sklearn)"}

results = {}
for name, make in MODELS.items():
    fill = (lambda a: a.fillna(-1.0)) if name in NEEDS_FILL else (lambda a: a)
    m = make()
    t0 = time.perf_counter(); m.fit(fill(X["tr"]), y["tr"]); secs = time.perf_counter() - t0
    pv = m.predict_proba(fill(X["va"]))[:, 1]; pt = m.predict_proba(fill(X["te"]))[:, 1]
    thr = best_f1_threshold(y["va"], pv)
    results[name] = {"train_seconds": secs, "threshold": thr, "val": scores(y["va"], pv, thr), "test": scores(y["te"], pt, thr)}
    if hasattr(m, "feature_importances_"):
        imp = pd.Series(m.feature_importances_, index=FEATURES).sort_values(ascending=False)
        results[name]["top_features"] = list(imp.index[:8])
    print(name, f"{secs:.1f}s", {k: round(v, 4) for k, v in results[name]["test"].items()})

spark_scores = HERE / "data" / "scores_spark_gbt.parquet"
if spark_scores.exists():
    s = pd.read_parquet(spark_scores); sv = s[s.split == "val"]; st = s[s.split == "test"]
    thr = best_f1_threshold(sv.label.to_numpy(), sv.p.to_numpy())
    results["GBTClassifier (Spark MLlib)"] = {
        "train_seconds": json.load(open(HERE / "data" / "spark_gbt_time.json"))["train_seconds"], "threshold": thr,
        "val": scores(sv.label.to_numpy(), sv.p.to_numpy(), thr), "test": scores(st.label.to_numpy(), st.p.to_numpy(), thr)}
    print("Spark GBT", {k: round(v, 4) for k, v in results["GBTClassifier (Spark MLlib)"]["test"].items()})

json.dump(results, open(HERE / "results.json", "w"), indent=2)
