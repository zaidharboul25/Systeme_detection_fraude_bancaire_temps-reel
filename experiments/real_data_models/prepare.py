"""Sparkov CSV -> features.parquet with a time-based train/val/test split (60/20/20 by time).

Every per-client feature uses only that client's earlier transactions (shift before any rolling/expanding),
so nothing from the current row or the future leaks in.
"""

from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
KAGGLE = [HERE / "data" / "kaggle" / "fraudTrain.csv", HERE / "data" / "kaggle" / "fraudTest.csv"]  # full set, 1.85M rows
TRUNCATED = HERE / "data" / "raw" / "credit_card_fraud_transactions.csv"  # earlier 1.05M-row copy (Excel row limit)
OUT = HERE / "data" / "features.parquet"

CATEGORIES = ["entertainment", "food_dining", "gas_transport", "grocery_net", "grocery_pos", "health_fitness", "home",
              "kids_pets", "misc_net", "misc_pos", "personal_care", "shopping_net", "shopping_pos", "travel"]


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 6371.0 * 2 * np.arcsin(np.sqrt(a))


def build(d: pd.DataFrame) -> pd.DataFrame:
    # cc_num was stored as a float and lost digits (943 values for 965 people): key on the person too
    d["client"] = d.groupby(["cc_num", "first", "last", "dob"], sort=False).ngroup()
    d["t"] = d["unix_time"].astype("int64")  # seconds; trans_date_trans_time has no seconds
    d = d.sort_values(["t", "trans_num"], kind="stable").reset_index(drop=True)
    ts = pd.to_datetime(d["t"], unit="s")

    f = pd.DataFrame({"client": d["client"], "t": d["t"], "label": d["is_fraud"].astype("int8")})
    f["amt"] = d["amt"]
    f["log_amt"] = np.log1p(d["amt"])
    f["hour"] = ts.dt.hour
    f["dow"] = ts.dt.day_of_week
    f["is_night"] = f["hour"].isin([22, 23, 0, 1, 2, 3, 4, 5]).astype("int8")
    f["category"] = pd.Categorical(d["category"], categories=CATEGORIES).codes.astype("int8")
    f["is_online"] = d["category"].str.endswith("_net").astype("int8")
    f["gender_f"] = (d["gender"] == "F").astype("int8")
    if d["dob"].str.contains("-").all():  # Kaggle: YYYY-MM-DD
        dob = pd.to_datetime(d["dob"], format="%Y-%m-%d")
    else:  # truncated copy: m/d/yy, two-digit years
        dob = pd.to_datetime(d["dob"], format="%m/%d/%y").map(lambda x: x.replace(year=x.year - 100) if x.year > 2005 else x)
    f["age"] = (ts - dob).dt.days / 365.25
    f["log_city_pop"] = np.log1p(d["city_pop"])
    f["dist_home_km"] = haversine_km(d["lat"], d["long"], d["merch_lat"], d["merch_long"])

    g = f.groupby("client", sort=False)
    prev_amt = g["amt"].shift()
    f["n_prev"] = g.cumcount()
    f["mean_amt_prev"] = prev_amt.groupby(f["client"]).transform(lambda s: s.expanding().mean())
    f["std_amt_prev"] = prev_amt.groupby(f["client"]).transform(lambda s: s.expanding().std())
    f["amt_ratio_mean"] = f["amt"] / f["mean_amt_prev"]
    f["amt_z"] = (f["amt"] - f["mean_amt_prev"]) / f["std_amt_prev"].replace(0, np.nan)
    f["secs_since_prev"] = g["t"].diff()
    f["log_secs_since_prev"] = np.log1p(f["secs_since_prev"])
    prev_dist = g["dist_home_km"].shift()
    f["dist_vs_usual"] = f["dist_home_km"] - prev_dist.groupby(f["client"]).transform(lambda s: s.expanding().mean())
    f["same_cat_prev_share"] = _same_category_share(f)

    # counts and amounts in the 1 h / 24 h before the current transaction (closed="left": current row excluded)
    s = f.sort_values(["client", "t"], kind="stable")
    keyed = s.assign(one=1.0).set_index(pd.to_datetime(s["t"], unit="s"))
    for win in ("1h", "24h"):
        roll = keyed.groupby("client")[["one", "amt"]].rolling(win, closed="left").sum()  # rows in s order
        f.loc[s.index, f"n_{win}"] = roll["one"].fillna(0).to_numpy()
        f.loc[s.index, f"amt_{win}"] = roll["amt"].fillna(0).to_numpy()
    f["amt_vs_24h"] = f["amt"] / (f["amt_24h"] + 1)

    n = len(f)
    f["split"] = np.where(np.arange(n) < 0.6 * n, "train", np.where(np.arange(n) < 0.8 * n, "val", "test"))
    f["trans_num"] = d["trans_num"]
    return f


def _same_category_share(f: pd.DataFrame) -> pd.Series:
    """Share of the client's earlier transactions in the same category as this one."""
    cnt = f.groupby(["client", "category"], sort=False).cumcount()
    return cnt / f["n_prev"].replace(0, np.nan)


def main() -> None:
    import sys
    d = pd.read_csv(TRUNCATED, index_col=0) if "--truncated" in sys.argv else \
        pd.concat([pd.read_csv(p, index_col=0) for p in KAGGLE], ignore_index=True)
    f = build(d)
    f.to_parquet(OUT, index=False)
    print(f.shape, f.groupby("split")["label"].agg(["size", "sum"]).to_dict())
    print(f.groupby("split")["t"].agg(["min", "max"]).apply(lambda c: pd.to_datetime(c, unit="s")).to_string())


if __name__ == "__main__":
    main()
