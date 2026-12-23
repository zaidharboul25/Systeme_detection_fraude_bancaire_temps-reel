"""Score a payment with the three compared models and say what pushed each score, without Spark or TensorFlow:
- XGBoost: the live model file, with its exact SHAP values (pred_contribs), in log-odds.
- Random Forest (Spark MLlib): its trees, exported to arrays (prediction_table.py page) and walked in NumPy; the cause is
  the path decomposition (each split's change in the share of fraud rows, averaged over the 100 trees), in probability.
- Keras: its weights run in NumPy; the cause is the change in probability when one feature is set to its training
  average (occlusion), because a network has no exact per-feature split of its score.
prediction_table.py checks the NumPy scores against the real models' scores before writing the files.
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "streaming"))
import xgb_features as xf  # noqa: E402  the live scorer's feature code


def keras_inputs(x: np.ndarray, k: dict) -> np.ndarray:
    """Network inputs, the same function in training (train_keras_live.py) and here: clip to the training range,
    signed log of the skewed features, then scale. Missing values become the centre (0), as in training."""
    raw = x
    if "lo" in k:
        x = np.clip(x, k["lo"], k["hi"])
    if "logm" in k:
        x = np.where(k["logm"], np.sign(x) * np.log1p(np.abs(x)), x)
    z = np.nan_to_num((x - k["mean"]) / k["std"], nan=0.0)
    if "cat_col" in k:  # v3: shop type one-hot instead of its code, hour also as a point on a circle
        c, h = int(k["cat_col"]), int(k["hour_col"])
        cat = np.nan_to_num(raw[:, c], nan=-1).astype(int)
        z = z.copy()
        z[:, c] = 0.0
        ang = 2 * np.pi * np.nan_to_num(raw[:, h]) / 24
        z = np.hstack([z, (cat[:, None] == np.arange(int(k["n_cat"]))).astype(z.dtype), np.sin(ang)[:, None], np.cos(ang)[:, None]])
    if "guard" in k:  # v3: wide bound in robust units, after the log
        z = np.clip(z, -float(k["guard"]), float(k["guard"]))
    return z


def _sigmoid(z):
    return 1.0 / (1.0 + np.exp(-z))


class Models:
    def __init__(self, folder: Path):
        t = np.load(folder / "rf_trees.npz")
        self.t = {k: t[k] for k in t.files}
        k = np.load(folder / "keras_weights.npz")
        self.k = {n: k[n] for n in k.files}
        self.booster = None

    def rf(self, x: np.ndarray):
        x = np.where(np.isnan(x), -1.0, x)  # the Spark job filled missing values with -1 before training
        t, rows = self.t, np.arange(len(x))
        p, contrib = np.zeros(len(x)), np.zeros_like(x)
        for root in t["roots"]:
            node = np.full(len(x), root)
            while True:
                inner = t["feature"][node] >= 0
                if not inner.any():
                    break
                f = t["feature"][node]
                go_left = x[rows, np.maximum(f, 0)] <= t["threshold"][node]
                child = np.where(go_left, t["left"][node], t["right"][node])
                child = np.where(inner, child, node)
                np.add.at(contrib, (rows[inner], f[inner]), t["value"][child[inner]] - t["value"][node[inner]])
                node = child
            p += t["value"][node]
        n = len(t["roots"])
        return p / n, contrib / n

    def _keras_p(self, z: np.ndarray) -> np.ndarray:
        k = self.k
        h = np.maximum(z @ k["W0"] + k["b0"], 0)
        h = np.maximum(h @ k["W1"] + k["b1"], 0)
        return _sigmoid(h @ k["W2"] + k["b2"]).ravel()

    def keras(self, x: np.ndarray):
        z = keras_inputs(x, self.k)
        p = self._keras_p(z)
        contrib = np.zeros_like(z)
        for j in range(z.shape[1]):
            z0 = z.copy()
            z0[:, j] = 0.0
            contrib[:, j] = p - self._keras_p(z0)
        return p, contrib

    def xgb(self, x: np.ndarray):
        import xgboost as xgb
        if self.booster is None:
            self.booster = xgb.Booster()
            self.booster.load_model(ROOT / "models" / "xgb" / "model.json")
        d = xgb.DMatrix(x, missing=np.nan, feature_names=xf.FEATURES)
        c = self.booster.predict(d, pred_contribs=True)
        return _sigmoid(c.sum(axis=1)), c[:, :-1]  # last column: the base value


def client_features(hist: pd.DataFrame, static: dict, ts: str, amt: float, category: str, lat: float, lon: float) -> list:
    """The 24 features of a made-up payment, from the client's real payments strictly before ts."""
    state = xf.empty_state()
    for r in hist[hist["ts"] < ts].itertuples(index=False):
        xf.update(state, static, r.ts, r.amt, r.category, r.merch_lat, r.merch_long)
    return xf.features(state, static, ts, amt, category, lat, lon)
