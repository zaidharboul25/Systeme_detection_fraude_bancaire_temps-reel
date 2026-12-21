"""Shared feature list and metrics: every model is scored by the same code."""

import numpy as np
from sklearn.metrics import average_precision_score, precision_recall_curve

FEATURES = ["amt", "log_amt", "hour", "dow", "is_night", "category", "is_online", "gender_f", "age", "log_city_pop",
            "dist_home_km", "n_prev", "mean_amt_prev", "std_amt_prev", "amt_ratio_mean", "amt_z", "log_secs_since_prev",
            "dist_vs_usual", "same_cat_prev_share", "n_1h", "amt_1h", "n_24h", "amt_24h", "amt_vs_24h"]


def best_f1_threshold(y, p) -> float:
    """Threshold that maximises F1 on validation (chosen there, then applied unchanged to test)."""
    prec, rec, thr = precision_recall_curve(y, p)
    f1 = 2 * prec[:-1] * rec[:-1] / np.clip(prec[:-1] + rec[:-1], 1e-12, None)
    return float(thr[int(np.argmax(f1))])


def scores(y, p, thr) -> dict:
    pred = p >= thr
    tp = int((pred & (y == 1)).sum()); fp = int((pred & (y == 0)).sum()); fn = int((~pred & (y == 1)).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"auc_pr": float(average_precision_score(y, p)), "precision": precision, "recall": recall, "f1": f1,
            "tp": tp, "fp": fp, "fn": fn, "alerts_per_1000": 1000 * (tp + fp) / len(y)}


if __name__ == "__main__":  # self-check
    y = np.array([0, 0, 1, 1]); p = np.array([0.1, 0.6, 0.4, 0.9])
    s = scores(y, p, 0.5)
    assert (s["tp"], s["fp"], s["fn"]) == (1, 1, 1) and abs(s["f1"] - 0.5) < 1e-9
    assert best_f1_threshold(y, p) in (0.4, 0.9)
    print("common.py self-check ok")
