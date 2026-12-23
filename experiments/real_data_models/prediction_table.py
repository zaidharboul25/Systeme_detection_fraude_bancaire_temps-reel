"""One row per test payment (the 321,186 from 2026-06-04) with its details, the 24 features and the three models'
scores, for the dashboard's Prediction page: data/eval/prediction_test_set.parquet. Thresholds come from
same_test_set.json (XGBoost, Spark Random Forest) and keras_results.json.

python prediction_table.py    (after same_test_set.py score and train_keras_live.py)
"""

import json
import sys

import numpy as np

import pandas as pd

ARGS, sys.argv = sys.argv[1:], sys.argv[:1]
import train_xgb_live as base  # noqa: E402
from same_test_set import HERE, SPARK, features, split  # noqa: E402
from to_pipeline_schema import KAGGLE, static_table  # noqa: E402

OUT = base.ROOT / "data" / "eval" / "prediction_test_set.parquet"
KERAS = "_improved" if (HERE / "keras_results_improved.json").exists() else ""  # the dashboard uses the improved network when trained


def main() -> None:
    _, _, test = split(features())
    cols = base.xf.FEATURES
    raw = pd.concat([pd.read_csv(p, usecols=["trans_num", "cc_num", "first", "last", "category", "amt", "merchant", "city"])
                     for p in KAGGLE]).set_index("trans_num")
    t = test[["id_transaction", "day", "label"] + cols].reset_index(drop=True)
    info = raw.reindex(t["id_transaction"])
    t["id_client"] = info["cc_num"].to_numpy()
    t["cardholder"] = (info["first"] + " " + info["last"]).to_numpy()
    t["shop_type"], t["amount"] = info["category"].to_numpy(), info["amt"].to_numpy()
    t["merchant"] = info["merchant"].str.removeprefix("fraud_").to_numpy()
    t["city"] = info["city"].to_numpy()
    booster = base.xgb.Booster()
    booster.load_model(base.ROOT / "models" / "xgb" / "model.json")
    t["p_xgb"] = booster.inplace_predict(test[cols].to_numpy("float32"))
    t["p_keras"] = pd.read_parquet(HERE / f"keras_test_scores{KERAS}.parquet").set_index("id_transaction")["p"].reindex(t["id_transaction"]).to_numpy()
    t["p_rf"] = pd.read_parquet(SPARK / "scores.parquet").set_index("id_transaction")["p"].reindex(t["id_transaction"]).to_numpy()
    assert t[["p_xgb", "p_keras", "p_rf", "id_client"]].notna().all().all(), "a score or a cardholder is missing"
    same = json.loads((HERE / "same_test_set.json").read_text())
    thresholds = {"p_xgb": same["XGBoost"]["threshold"], "p_rf": same["Random Forest"]["threshold"],
                  "p_keras": json.loads((HERE / f"keras_results{KERAS}.json").read_text())["threshold"]}
    for c, thr in thresholds.items():  # same alerts as the comparison page
        n = int((t[c] >= thr).sum())
        print(f"{c}: threshold {thr:.4f}, {n:,} alerts")
    t.attrs = {}
    t.to_parquet(OUT, index=False)
    (OUT.with_suffix(".thresholds.json")).write_text(json.dumps(thresholds))
    print(f"{len(t):,} payments, {int(t.label.sum()):,} frauds -> {OUT}")


PRED = base.ROOT / "data" / "eval" / "predict"


def rf_arrays() -> dict:
    """Spark MLlib forest (data/eval/spark_rf/model) -> flat node arrays the dashboard walks in NumPy."""
    d = pd.concat([pd.read_parquet(p) for p in sorted((SPARK / "model" / "data").glob("*.parquet"))])
    n = pd.json_normalize(d["nodeData"].tolist())
    n["tree"] = d["treeID"].to_numpy()
    n = n.sort_values(["tree", "id"]).reset_index(drop=True)
    start = n.groupby("tree")["id"].transform(lambda s: s.index.min())  # global index of each tree's node 0
    leaf = n["leftChild"].to_numpy() < 0
    stats = np.stack(n["impurityStats"].to_numpy())
    return {"feature": np.where(leaf, -1, n["split.featureIndex"].fillna(-1)).astype("int32"),
            "threshold": np.array([0.0 if l else float(t[0]) for l, t in zip(leaf, n["split.leftCategoriesOrThreshold"])]),
            "left": np.where(leaf, -1, n["leftChild"] + start).astype("int64"),
            "right": np.where(leaf, -1, n["rightChild"] + start).astype("int64"),
            "value": stats[:, 1] / stats.sum(axis=1),  # share of fraud rows in the node
            "roots": n.index[n["id"] == 0].to_numpy()}


def history() -> pd.DataFrame:
    """Every Kaggle payment, dates shifted like training, sorted by client then time: the page replays one client's
    payments before the made-up one through xgb_features.update()."""
    d = pd.concat([pd.read_csv(p, usecols=["trans_date_trans_time", "cc_num", "first", "last", "category", "amt",
                                           "merchant", "merch_lat", "merch_long", "is_fraud", "trans_num", "city"])
                   for p in KAGGLE])
    d["ts"] = pd.to_datetime(d["trans_date_trans_time"]) + pd.Timedelta(days=2089)  # train_xgb_live asserts this shift
    d = d.sort_values(["cc_num", "ts", "trans_num"], kind="stable")
    return pd.DataFrame({"id_client": d["cc_num"], "cardholder": d["first"] + " " + d["last"], "home_city": d["city"],
                         "ts": d["ts"].dt.strftime("%Y-%m-%dT%H:%M:%S"), "amt": d["amt"], "category": d["category"],
                         "merchant": d["merchant"].str.removeprefix("fraud_"), "merch_lat": d["merch_lat"],
                         "merch_long": d["merch_long"], "is_fraud": d["is_fraud"]})


def export_page_models() -> None:
    import numpy as np
    sys.path.insert(0, str(base.ROOT / "dashboard"))
    import explain  # the page's own NumPy scoring: checked here against the real models' scores
    PRED.mkdir(parents=True, exist_ok=True)
    np.savez(PRED / "rf_trees.npz", **rf_arrays())
    k = np.load(HERE / f"keras_weights{KERAS}.npz")
    np.savez(PRED / "keras_weights.npz", **{n: k[n] for n in k.files})
    history().to_parquet(PRED / "history.parquet", index=False, row_group_size=20000)
    raw = pd.concat([pd.read_csv(p, usecols=["cc_num", "gender", "city_pop", "lat", "long", "dob", "trans_date_trans_time"])
                     for p in KAGGLE]).sort_values("trans_date_trans_time", kind="stable").rename(columns={"cc_num": "id_client"})
    stat = static_table(raw, pd.Timedelta(days=2089)).reset_index()  # as in training
    who = pd.concat([pd.read_csv(p, usecols=["cc_num", "first", "last", "gender", "city", "state", "city_pop", "job"])
                     for p in KAGGLE]).drop_duplicates("cc_num").rename(columns={"cc_num": "id_client"})
    stat.merge(who, on="id_client", how="left").to_parquet(PRED / "clients.parquet", index=False)  # + profile for the card
    t = pd.read_parquet(OUT).sample(3000, random_state=1)
    x = t[base.xf.FEATURES].to_numpy("float64")
    m = explain.Models(PRED)
    for name, mine, real in (("rf", m.rf(x)[0], t["p_rf"]), ("keras", m.keras(x)[0], t["p_keras"])):
        diff = float(np.abs(mine - real.to_numpy()).max())
        print(f"{name}: NumPy vs real model, largest difference {diff:.1e}")
        assert diff < 1e-4, name


if __name__ == "__main__":
    if ARGS != ["page"]:
        main()
    export_page_models()
