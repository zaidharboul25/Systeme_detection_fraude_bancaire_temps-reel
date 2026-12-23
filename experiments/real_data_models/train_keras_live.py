"""Keras comparison (project plan: MLlib vs Keras), on exactly the XGBoost setup: all 999 Kaggle cardholders, the
24 per-client features of streaming/xgb_features.py, the same time split (train / validation days / test from
2026-06-04) and the same threshold rule (validation recall 0.90). Offline only: the Spark image has no TensorFlow.
The dashboard runs the saved weights in NumPy, with the same input function (dashboard/explain.py keras_inputs).

python train_keras_live.py              plain network -> keras_results.json, keras_weights.npz, keras_test_scores.parquet
python train_keras_live.py --improved   inputs clipped to 0.1-99.9 % of training, signed log of skewed features,
                                        robust scaling, fraud class weighted, small grid picked on validation AUC-PR
                                        -> the same files with the suffix _improved
python train_keras_live.py --augment    improved + training frauds copied at 2-5x the amount -> suffix _v2
python train_keras_live.py --v7 --slice-weight 0.3   v6 with generated rows weighted 0.3, Kaggle-only validation -> _v7w03
python train_keras_live.py --v6         v5 with the slice from our own generator (D:/EMSI/5emme/sparkov_extra/own_fraud_data.csv) -> _v6
python train_keras_live.py --v5         v4 on Kaggle + the extra Sparkov slice (D:/EMSI/5emme/sparkov_extra) -> suffix _v5
python train_keras_live.py --v4         v1 inputs without any clipping: signed log of skewed features, then mean/std -> _v4
python train_keras_live.py --v3b        v3 with standard scaling (mean/std) after the log on the uncapped features -> _v3b
python train_keras_live.py --v3         improved, no caps on amount/spending/distance (wide guard after the log), shop type
                                        one-hot, hour sin/cos -> suffix _v3
(system Python with TensorFlow 2.x / Keras 3; plain about 2 minutes, improved about 15 minutes on CPU)
"""

import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

AUGMENT = "--augment" in sys.argv[1:]  # improved + scaled-up fraud copies, saved with suffix _v2
V7 = "--v7" in sys.argv[1:]  # v6 with the generated rows down-weighted (--slice-weight w), Kaggle-only validation -> _v7wNN
SLICE_W = float(sys.argv[sys.argv.index("--slice-weight") + 1]) if "--slice-weight" in sys.argv else 0.5
V6 = V7 or "--v6" in sys.argv[1:]  # v5 with the slice from our own generator instead of Sparkov -> _v6
V5 = V6 or "--v5" in sys.argv[1:]  # v4 trained on Kaggle + the extra Sparkov slice (big and far frauds) -> _v5
V4 = V5 or "--v4" in sys.argv[1:]  # v1 inputs, no clipping at all: signed log of skewed features, then mean/std -> _v4
V3B = "--v3b" in sys.argv[1:]  # v3 with mean/std scaling (after the log) on the uncapped features -> _v3b
V3 = V3B or "--v3" in sys.argv[1:]  # improved, no caps on amount/spending/distance, shop type one-hot, hour sin/cos -> _v3
IMPROVED = AUGMENT or V3 or V4 or "--improved" in sys.argv[1:]
sys.argv = sys.argv[:1]  # train_xgb_live and same_test_set read their mode from argv
import train_xgb_live as base  # noqa: E402  same features, split, threshold rule and metrics
from same_test_set import features, split  # noqa: E402  cached features, same split

sys.path.insert(0, str(base.ROOT / "dashboard"))
from explain import keras_inputs  # noqa: E402  the dashboard's own input function

import keras  # noqa: E402
from keras import layers  # noqa: E402
from sklearn.metrics import average_precision_score  # noqa: E402

HERE = Path(__file__).resolve().parent
SFX = f"_v7w{round(SLICE_W * 10):02d}" if V7 else "_v6" if V6 else "_v5" if V5 else "_v4" if V4 else "_v3b" if V3B else "_v3" if V3 else "_v2" if AUGMENT else "_improved" if IMPROVED else ""
# heavy right tails (amounts, counts, distances): a signed log keeps large values ordered without letting them dominate
SKEWED = {"amt", "mean_amt_prev", "std_amt_prev", "amt_ratio_mean", "amt_z", "dist_home_km", "dist_vs_usual", "n_prev",
          "n_1h", "amt_1h", "n_24h", "amt_24h", "amt_vs_24h"}
# v3: these keep their full range (log + robust scaling only), so 5K / 28K USD and 140 / 5,000 km stay apart
UNCAPPED = {"amt", "amt_24h", "amt_1h", "amt_vs_24h", "amt_ratio_mean", "amt_z", "std_amt_prev", "n_prev", "dist_home_km",
            "dist_vs_usual"}
GUARD = 50.0  # v3 guard: |scaled input| <= 50 robust units after the log (inf / corrupt values only)
# (hidden 1, hidden 2, dropout, learning rate); the improved run keeps the best on validation AUC-PR
GRID = [(128, 64, 0.2, 1e-3), (256, 128, 0.3, 1e-3), (128, 64, 0.1, 5e-4), (64, 32, 0.1, 1e-3)] if IMPROVED else [(128, 64, 0.2, 1e-3)]
if AUGMENT or V3 or V4:
    GRID = [(256, 128, 0.3, 1e-3)]  # the configuration the improved grid picked


def input_params(train: pd.DataFrame, cols: list) -> dict:
    """Everything keras_inputs needs, fitted on the training days only."""
    if not IMPROVED:
        return {"mean": train[cols].mean().to_numpy(), "std": train[cols].std().replace(0, 1).to_numpy()}
    k = {"lo": train[cols].quantile(0.001).to_numpy(), "hi": train[cols].quantile(0.999).to_numpy(),
         "logm": np.array([c in SKEWED for c in cols])}
    if V3:
        free = np.array([c in UNCAPPED for c in cols])
        k["lo"], k["hi"] = np.where(free, -np.inf, k["lo"]), np.where(free, np.inf, k["hi"])
    t = np.clip(train[cols].to_numpy("float64"), k["lo"], k["hi"])
    t = np.where(k["logm"], np.sign(t) * np.log1p(np.abs(t)), t)
    med = np.nanmedian(t, axis=0)
    iqr = np.nanpercentile(t, 75, axis=0) - np.nanpercentile(t, 25, axis=0)
    std = np.nanstd(t, axis=0)
    k["mean"], k["std"] = med, np.where(iqr > 0, iqr, np.where(std > 0, std, 1.0))  # robust centre and scale
    if V4:
        del k["lo"], k["hi"]
        t = train[cols].to_numpy("float64")
        t = np.where(k["logm"], np.sign(t) * np.log1p(np.abs(t)), t)
        sd = np.nanstd(t, axis=0)
        k["mean"], k["std"] = np.nanmean(t, axis=0), np.where(sd > 0, sd, 1.0)
    if V3:
        k["cat_col"], k["hour_col"], k["n_cat"] = cols.index("category"), cols.index("hour"), len(base.xf.CATEGORIES)
        k["guard"] = GUARD
        if V3B:
            k["mean"] = np.where(free, np.nanmean(t, axis=0), k["mean"])
            k["std"] = np.where(free, np.where(std > 0, std, 1.0), k["std"])
    return k


SAMPLE_W = None  # v7: per-row loss weight (fraud x10, generated rows x SLICE_W)


def fit(x, y, h1, h2, drop, lr):
    keras.utils.set_random_seed(7)
    model = keras.Sequential([layers.Input((x["train"].shape[1],)), layers.Dense(h1, activation="relu"), layers.Dropout(drop),
                              layers.Dense(h2, activation="relu"), layers.Dropout(drop), layers.Dense(1, activation="sigmoid")])
    model.compile(optimizer=keras.optimizers.Adam(lr), loss="binary_crossentropy", metrics=[keras.metrics.AUC(curve="PR", name="auc_pr")])
    hist = model.fit(x["train"], y["train"], validation_data=(x["val"], y["val"]), epochs=60 if IMPROVED else 30, batch_size=4096,
                     verbose=2, class_weight=None if SAMPLE_W is not None else {0: 1.0, 1: 10.0} if IMPROVED else None,
                     sample_weight=SAMPLE_W,
                     callbacks=[keras.callbacks.EarlyStopping("val_auc_pr", mode="max", patience=6 if IMPROVED else 4,
                                                              restore_best_weights=True)])
    return model, hist


def scaled_frauds(train: pd.DataFrame) -> pd.DataFrame:
    """Copies of training frauds at 2x..5x the amount; amount features recomputed (windows exclude the payment itself)."""
    fr = train[train["label"] == 1]
    out = []
    for s in (2.0, 3.0, 4.0, 5.0):
        c = fr.copy()
        c["amt"] = fr["amt"] * s
        c["log_amt"] = np.log1p(c["amt"])
        c["amt_ratio_mean"] = fr["amt_ratio_mean"] * s
        c["amt_z"] = (c["amt"] - fr["mean_amt_prev"]) / fr["std_amt_prev"]
        c["amt_vs_24h"] = fr["amt_vs_24h"] * s
        out.append(c)
    return pd.concat(out, ignore_index=True)


# outside the repo, never overwritten
EXTRA_CSV = HERE.parents[2] / ("sparkov_extra/own_fraud_data.csv" if V6 else "sparkov_extra/sparkov_extra_big_far.csv")
EXTRA_CACHE = HERE / "data" / ("features_own.parquet" if V6 else "features_extra.parquet")


def extra_features() -> pd.DataFrame:
    """The extra slice's 24 features, same feature code and same calendar shift as Kaggle, its own customers."""
    if EXTRA_CACHE.exists():
        return pd.read_parquet(EXTRA_CACHE)
    f = base.build([EXTRA_CSV])
    f.to_parquet(EXTRA_CACHE, index=False)
    return f


def main() -> None:
    train, val, test = split(features())
    if V5:
        etr, eva, ete = split(extra_features())
        n_kaggle = len(train)
        train = pd.concat([train, etr], ignore_index=True)
        if V7:  # Kaggle-only validation: early stopping and threshold fit real payments
            global SAMPLE_W
            SAMPLE_W = np.where(train["label"].to_numpy() == 1, 10.0, 1.0) * np.where(np.arange(len(train)) < n_kaggle, 1.0, SLICE_W)
        else:
            val = pd.concat([val, eva], ignore_index=True)
        print("v5 train rows", len(train), "frauds", int(train["label"].sum()), "| extra test rows", len(ete))
    cols = base.xf.FEATURES
    k = input_params(train, cols)  # from real rows only
    if AUGMENT:
        train = pd.concat([train, scaled_frauds(train)], ignore_index=True)
        print("augmented train rows", len(train), "frauds", int(train["label"].sum()))
    x = {n: keras_inputs(d[cols].to_numpy("float64"), k).astype("float32") for n, d in (("train", train), ("val", val), ("test", test))}
    y = {n: d["label"].to_numpy("float32") for n, d in (("train", train), ("val", val), ("test", test))}

    best, tried, t0 = None, [], time.time()
    for h1, h2, drop, lr in GRID:
        model, hist = fit(x, y, h1, h2, drop, lr)
        ap = float(average_precision_score(y["val"], model.predict(x["val"], batch_size=65536, verbose=0).ravel()))
        tried.append({"hidden": [h1, h2], "dropout": drop, "learning_rate": lr, "epochs": len(hist.history["loss"]), "validation_auc_pr": ap})
        print("tried", tried[-1])
        if best is None or ap > best[0]:
            best = (ap, model, hist, tried[-1])
    seconds = time.time() - t0
    _, model, hist, cfg = best

    pv, pt = (model.predict(x[n], batch_size=65536, verbose=0).ravel() for n in ("val", "test"))
    thr = base.recall_threshold(y["val"], pv, 0.90)
    test_m = base.summary(y["test"], pt, thr)
    test_m["f1"] = 2 * test_m["precision"] * test_m["recall"] / max(test_m["precision"] + test_m["recall"], 1e-9)
    name = f"Keras MLP {cfg['hidden'][0]}-{cfg['hidden'][1]}, ReLU, dropout {cfg['dropout']}, Adam {cfg['learning_rate']:g}, early stopping on validation AUC-PR"
    if IMPROVED:
        name += (", v3: no caps on amount, spending and distance, shop type one-hot, hour sin/cos" if V3 else "") + (", v4: no clipping, signed log then standard scaling" if V4 else "") + (f", v7: our generated slice weighted {SLICE_W:g}, Kaggle-only validation" if V7 else ", v6: trained with our own generated slice" if V6 else ", v5: trained with the extra Sparkov slice" if V5 else "") + (", log then standard scaling on the uncapped features" if V3B else "")
        name += (", plus training frauds copied at 2-5x the amount" if AUGMENT else "") + ", inputs clipped to 0.1-99.9 % of training, signed log of skewed features, robust scaling, fraud class weight 10"
    out = {"model": name, "keras_version": keras.__version__, "epochs_run": len(hist.history["loss"]), "train_seconds": round(seconds),
           "threshold": thr, "train_auc_pr": float(average_precision_score(y["train"], model.predict(x["train"], batch_size=65536, verbose=0).ravel())),
           "validation_auc_pr": float(average_precision_score(y["val"], pv)), "test": test_m, "grid": tried}
    (HERE / f"keras_results{SFX}.json").write_text(json.dumps(out, indent=2))
    (HERE / f"keras_history{SFX}.json").write_text(json.dumps({n: [float(v) for v in vs] for n, vs in hist.history.items()}))  # loss figure
    dense = [l for l in model.layers if l.get_weights()]
    np.savez(HERE / f"keras_weights{SFX}.npz", **k, **{f"{n}{i}": w for i, l in enumerate(dense) for n, w in zip("Wb", l.get_weights())})
    if V5:  # the original Kaggle test set stays "test"; the extra slice's test days are reported apart
        xe = keras_inputs(ete[cols].to_numpy("float64"), k).astype("float32")
        pe = model.predict(xe, batch_size=65536, verbose=0).ravel()
        out["test_extra"] = base.summary(ete["label"].to_numpy(), pe, thr)
        (HERE / f"keras_results{SFX}.json").write_text(json.dumps(out, indent=2))
        print("test_extra", out["test_extra"])
    pd.DataFrame({"id_transaction": test["id_transaction"].to_numpy(), "p": pt}).to_parquet(HERE / f"keras_test_scores{SFX}.parquet", index=False)
    print(json.dumps({n: out[n] for n in ("model", "epochs_run", "threshold", "validation_auc_pr", "test")}, indent=1))


if __name__ == "__main__":
    main()
