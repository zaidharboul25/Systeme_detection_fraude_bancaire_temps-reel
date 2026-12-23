"""Per-client features for the XGBoost scorer, one payment at a time (no pandas, no Spark).

The same code builds the training set (experiments/real_data_models/train_xgb_live.py), seeds the client state
(hbase/bootstrap_xgb_state.py) and scores live (fraud_scorer.py --model xgb), so training and serving cannot drift.
Feature definitions follow experiments/real_data_models/prepare.py: every per-client value uses only earlier payments.
State is a small JSON-able dict per client, stored in HBase profils as the cell stats:xgb.
"""

from __future__ import annotations

import math
from datetime import datetime

FEATURES = ["amt", "log_amt", "hour", "dow", "is_night", "category", "is_online", "gender_f", "age", "log_city_pop",
            "dist_home_km", "n_prev", "mean_amt_prev", "std_amt_prev", "amt_ratio_mean", "amt_z", "log_secs_since_prev",
            "dist_vs_usual", "same_cat_prev_share", "n_1h", "amt_1h", "n_24h", "amt_24h", "amt_vs_24h"]
CATEGORIES = ["entertainment", "food_dining", "gas_transport", "grocery_net", "grocery_pos", "health_fitness", "home",
              "kids_pets", "misc_net", "misc_pos", "personal_care", "shopping_net", "shopping_pos", "travel"]
NAN = float("nan")


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    a = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(a))


def epoch(ts: str) -> int:
    """'2026-06-04T13:05:09' (naive, as in the messages) -> seconds."""
    return int((datetime.strptime(ts.replace("T", " "), "%Y-%m-%d %H:%M:%S") - datetime(1970, 1, 1)).total_seconds())


def empty_state() -> dict:
    # n, mean, m2: running amount stats (Welford); dsum: sum of earlier distances; cats: count per category;
    # recent: [t, amt] of the last 24 h
    return {"n": 0, "mean": 0.0, "m2": 0.0, "last_t": None, "dsum": 0.0, "cats": {}, "recent": []}


def features(state: dict, static: dict, ts: str, amt: float, category: str, merch_lat: float, merch_long: float) -> list:
    """Feature row for one payment, from the client's state BEFORE it (state is not changed)."""
    t = epoch(ts)
    dt = datetime.strptime(ts.replace("T", " "), "%Y-%m-%d %H:%M:%S")
    n = state["n"]
    mean = state["mean"] if n else NAN
    std = math.sqrt(state["m2"] / (n - 1)) if n >= 2 else NAN
    dist = haversine_km(static["lat"], static["long"], merch_lat, merch_long)
    in_1h = [a for (s, a) in state["recent"] if t - 3600 <= s < t]
    in_24h = [a for (s, a) in state["recent"] if t - 86400 <= s < t]
    amt_24h = sum(in_24h)
    secs = t - state["last_t"] if state["last_t"] is not None else NAN
    return [
        amt, math.log1p(amt), dt.hour, dt.weekday(), int(dt.hour >= 22 or dt.hour < 6),
        CATEGORIES.index(category) if category in CATEGORIES else -1, int(category.endswith("_net")),
        static["gender_f"], (t - static["dob_t"]) / 86400 / 365.25, static["log_city_pop"], dist,
        n, mean, std, amt / mean if n else NAN, (amt - mean) / std if std and std == std else NAN,
        math.log1p(secs) if secs == secs else NAN, dist - state["dsum"] / n if n else NAN,
        state["cats"].get(category, 0) / n if n else NAN,
        len(in_1h), sum(in_1h), len(in_24h), amt_24h, amt / (amt_24h + 1),
    ]


def update(state: dict, static: dict, ts: str, amt: float, category: str, merch_lat: float, merch_long: float) -> None:
    """Add one payment to the client's state (call after features())."""
    t = epoch(ts)
    state["n"] += 1
    delta = amt - state["mean"]
    state["mean"] += delta / state["n"]
    state["m2"] += delta * (amt - state["mean"])
    state["last_t"] = t
    state["dsum"] += haversine_km(static["lat"], static["long"], merch_lat, merch_long)
    state["cats"][category] = state["cats"].get(category, 0) + 1
    state["recent"] = [[s, a] for (s, a) in state["recent"] if s >= t - 86400] + [[t, amt]]


def static_from_row(row: dict) -> dict:
    """clients_xgb.csv row -> the per-client constants features() needs."""
    return {"gender_f": int(row["gender_f"]), "log_city_pop": float(row["log_city_pop"]), "lat": float(row["lat"]),
            "long": float(row["long"]), "dob_t": epoch(row["dob"] + "T00:00:00")}


if __name__ == "__main__":  # self-check against hand-computed values
    st = {"gender_f": 1, "log_city_pop": 5.0, "lat": 40.0, "long": -75.0, "dob_t": epoch("1980-01-01T00:00:00")}
    s = empty_state()
    f0 = features(s, st, "2026-06-04T23:30:00", 10.0, "grocery_pos", 40.0, -75.0)
    assert f0[11] == 0 and f0[12] != f0[12] and f0[19] == 0 and f0[4] == 1 and f0[10] == 0.0
    update(s, st, "2026-06-04T23:30:00", 10.0, "grocery_pos", 40.0, -75.0)
    update(s, st, "2026-06-05T00:00:00", 30.0, "misc_net", 40.0, -75.0)
    f2 = features(s, st, "2026-06-05T00:20:00", 40.0, "grocery_pos", 40.1, -75.0)
    assert f2[11] == 2 and f2[12] == 20.0 and abs(f2[13] - math.sqrt(200)) < 1e-9 and f2[18] == 0.5
    assert f2[19] == 2 and f2[20] == 40.0 and f2[21] == 2 and abs(f2[10] - 11.12) < 0.01
    print("xgb_features self-check ok")
