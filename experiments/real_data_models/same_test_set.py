"""Random Forest (Spark MLlib) vs XGBoost, the fair way: same 24 features, same training days, same validation days
for the threshold (validation recall 0.90), and the exact same test set (every payment from 2026-06-04, all 999
cardholders: the 321,186 payments the live replay sends).

python same_test_set.py export    features with their split -> data/eval/spark_rf/ (read by ml/spark_rf_same_test.py)
docker exec fraud-spark spark-submit --master 'local[3]' --driver-memory 1500m /workspace/ml/spark_rf_same_test.py
python same_test_set.py score     both models on the same test set -> same_test_set.json, same_test_set_scores.csv.gz
"""

import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

MODE = sys.argv[1] if len(sys.argv) > 1 else "score"
sys.argv = sys.argv[:1]
import train_xgb_live as base  # noqa: E402  features, split, threshold rule, metrics
from to_pipeline_schema import TEST_START  # noqa: E402

HERE = Path(__file__).resolve().parent
CACHE = HERE / "data" / "features_999.pkl"  # the 1.85 M feature rows take minutes to build; Keras reuses them
SPARK = base.ROOT / "data" / "eval" / "spark_rf"


def features() -> pd.DataFrame:
    if CACHE.with_suffix(".parquet").exists():  # parquet copy: readable by both Python environments
        return pd.read_parquet(CACHE.with_suffix(".parquet"))
    if CACHE.exists():
        return pd.read_pickle(CACHE)
    f = base.build()
    CACHE.parent.mkdir(exist_ok=True)
    f.to_pickle(CACHE)
    return f


def split(f: pd.DataFrame):
    days = sorted(f["day"].unique())
    val_start = pd.Timestamp(days[round(len(days) * 0.70)])
    return f[f.day < val_start], f[(f.day >= val_start) & (f.day < TEST_START)], f[f.day >= TEST_START]


def export() -> None:
    train, val, test = split(features())
    cols = base.xf.FEATURES
    SPARK.mkdir(parents=True, exist_ok=True)
    out = pd.concat([d[cols + ["label", "id_transaction"]].assign(split=s) for s, d in (("train", train), ("val", val), ("test", test))])
    out[cols] = out[cols].astype("float64")
    out["label"] = out["label"].astype("float64")
    out.to_parquet(SPARK / "features.parquet", index=False)
    (SPARK / "features.json").write_text(json.dumps(cols))
    print(f"exported train {len(train):,} / val {len(val):,} / test {len(test):,} rows")


def metrics(y_val, p_val, y_test, p_test) -> dict:
    thr = base.recall_threshold(y_val, p_val, 0.90)
    m = base.summary(y_test, p_test, thr)
    m["f1"] = 2 * m["precision"] * m["recall"] / max(m["precision"] + m["recall"], 1e-9)
    m["threshold"] = thr
    return m


def score() -> None:
    train, val, test = split(features())
    cols = base.xf.FEATURES
    s = pd.read_parquet(SPARK / "scores.parquet").set_index("id_transaction")["p"]
    sv, st_ = s.reindex(val["id_transaction"]).to_numpy(), s.reindex(test["id_transaction"]).to_numpy()
    assert not np.isnan(sv).any() and not np.isnan(st_).any(), "Spark scores missing for some payments"
    booster = base.xgb.Booster()
    booster.load_model(base.ROOT / "models" / "xgb" / "model.json")  # the live model itself, not a retrain
    xv, xt = booster.inplace_predict(val[cols].to_numpy("float32")), booster.inplace_predict(test[cols].to_numpy("float32"))
    yv, yt = val["label"].to_numpy(), test["label"].to_numpy()
    spark_train = json.loads((SPARK / "train.json").read_text())
    out = {"Random Forest": {**metrics(yv, sv, yt, st_), "train_seconds": spark_train["train_seconds"]},
           "XGBoost": metrics(yv, xv, yt, xt),
           "_setup": {"features": cols, "train_rows": int(len(train)), "validation_rows": int(len(val)),
                      "test_rows": int(len(test)), "test_from": str(TEST_START.date()),
                      "random_forest": f"Spark MLlib RandomForestClassifier (Spark {spark_train['spark']}), {spark_train['params']}",
                      "xgboost": "models/xgb/model.json, the model the live scorer runs"}}
    (HERE / "same_test_set.json").write_text(json.dumps(out, indent=2))
    pd.DataFrame({"is_fraud": yt, "Random Forest": np.round(st_, 6), "XGBoost": np.round(xt, 6)}).to_csv(
        HERE / "same_test_set_scores.csv.gz", index=False)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    {"export": export, "score": score}[MODE]()
