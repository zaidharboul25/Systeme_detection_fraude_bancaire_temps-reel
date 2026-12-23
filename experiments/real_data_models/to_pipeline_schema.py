"""Kaggle Sparkov -> the three input files Zaid's pipeline reads (clients.csv, commercants.csv, transactions_50000.csv).

python to_pipeline_schema.py --clients 150 --out ../../data/raw
- A seeded sample of whole cardholders (every transaction of each sampled client), so per-client history stays complete.
- Timestamps are shifted by a whole number of days so that the pipeline's own 70/15/15 day split
  (ml/split_data.py, ml/train.py) puts the first test day on 2026-06-04, the date the rest of the pipeline expects
  (hbase/reset_state.sh cutoff, dashboard Hive query). Order, hours and gaps are unchanged.
- Payment city: Sparkov has only merchant coordinates, so it is the nearest cardholder city to them (879 known cities).
- Not in Sparkov, set to one constant: segment ("standard"), type_carte ("credit"), pays ("US").
  canal: "en_ligne" for *_net categories, "carte_presente" otherwise.
- City names are cut to 16 bytes: the scorer stores cities in 16 bytes (streaming/profile_codec.py CITY_WIDTH).
"""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
KAGGLE = [HERE / "data" / "kaggle" / "fraudTrain.csv", HERE / "data" / "kaggle" / "fraudTest.csv"]
TEST_START = pd.Timestamp("2026-06-04")


def short_city(name: str) -> str:
    return name.encode("utf-8")[:16].decode("utf-8", "ignore").strip()


def nearest_city(lat: np.ndarray, lon: np.ndarray, cities: pd.DataFrame) -> np.ndarray:
    """Index into `cities` of the nearest city (equirectangular distance; fine at this scale)."""
    clat, clon = np.radians(cities["lat"].to_numpy()), np.radians(cities["long"].to_numpy())
    out = np.empty(len(lat), dtype=np.int64)
    for i in range(0, len(lat), 20000):
        a, b = np.radians(lat[i:i + 20000])[:, None], np.radians(lon[i:i + 20000])[:, None]
        x = (b - clon) * np.cos((a + clat) / 2)
        out[i:i + 20000] = np.argmin(x * x + (a - clat) ** 2, axis=1)
    return out


def split_shift(days: list) -> pd.Timedelta:
    """Same rule as ml/split_data.py: test starts at index round(n*0.70) + round(n*0.15) of the sorted days."""
    n = len(days)
    return TEST_START - pd.Timestamp(days[round(n * 0.70) + round(n * 0.15)])


def static_table(d: pd.DataFrame, shift: pd.Timedelta) -> pd.DataFrame:
    """id_client -> gender_f, log_city_pop, lat, long, dob (shifted). d needs id_client and the Kaggle columns."""
    first = d.groupby("id_client").first()
    return pd.DataFrame({
        "gender_f": (first["gender"] == "F").astype(int), "log_city_pop": np.log1p(first["city_pop"]).round(6),
        "lat": first["lat"], "long": first["long"],
        "dob": (pd.to_datetime(first["dob"]) + shift).dt.strftime("%Y-%m-%d")}, index=first.index.rename("id_client"))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--clients", type=int, default=150)
    ap.add_argument("--seed", type=int, default=20261220)
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args()

    d = pd.concat([pd.read_csv(p, index_col=0) for p in KAGGLE], ignore_index=True)
    cities = d.groupby(["city", "state"], as_index=False)[["lat", "long"]].first()
    picked = pd.Series(sorted(d["cc_num"].unique())).sample(args.clients, random_state=args.seed)
    d = d[d["cc_num"].isin(set(picked))].copy()
    d["ts"] = pd.to_datetime(d["trans_date_trans_time"])
    d = d.sort_values(["ts", "trans_num"], kind="stable").reset_index(drop=True)

    shift = split_shift(sorted(d["ts"].dt.normalize().unique()))
    d["ts"] = d["ts"] + shift
    d["id_client"] = d["cc_num"].rank(method="dense").astype(int).map("C{:06d}".format)
    d["id_commercant"] = d["merchant"].rank(method="dense").astype(int).map("M{:05d}".format)
    d["pay_city"] = cities["city"].to_numpy()[nearest_city(d["merch_lat"].to_numpy(), d["merch_long"].to_numpy(), cities)]
    d["pay_city"] = d["pay_city"].map(short_city)
    d["home_city"] = d["city"].map(short_city)

    tx = pd.DataFrame({
        "id_transaction": d["trans_num"], "ts": d["ts"].dt.strftime("%Y-%m-%dT%H:%M:%S"), "id_client": d["id_client"],
        "id_commercant": d["id_commercant"], "categorie": d["category"], "montant": d["amt"].round(2),
        "canal": np.where(d["category"].str.endswith("_net"), "en_ligne", "carte_presente"), "ville": d["pay_city"],
        "pays": "US", "type_carte": "credit", "is_fraud": d["is_fraud"].astype(int),
        # extra trailing columns for the XGBoost scorer: the shop's position travels with the payment
        "merch_lat": d["merch_lat"].round(6), "merch_long": d["merch_long"].round(6)})

    first = d.groupby("id_client").agg(ville=("home_city", "first"), first_ts=("ts", "min"), dob=("dob", "first"))
    clients = pd.DataFrame({
        "id_client": first.index, "ville": first["ville"].to_numpy(), "segment": "standard",
        "date_inscription": first["first_ts"].dt.strftime("%Y-%m-%d").to_numpy(),
        "age": ((first["first_ts"] - shift - pd.to_datetime(first["dob"])).dt.days // 365).to_numpy()})

    merchants = d.groupby("id_commercant").agg(
        categorie=("category", lambda s: s.mode().iat[0]), ville=("pay_city", lambda s: s.mode().iat[0])).reset_index()

    # constants the XGBoost scorer needs per client (streaming/xgb_features.py); dob shifted like the payments
    clients_xgb = static_table(d, shift).loc[clients["id_client"]].reset_index()

    args.out.mkdir(parents=True, exist_ok=True)
    clients_xgb.to_csv(args.out / "clients_xgb.csv", index=False)
    clients.to_csv(args.out / "clients.csv", index=False)
    merchants.to_csv(args.out / "commercants.csv", index=False)
    tx.to_csv(args.out / "transactions_50000.csv", index=False)  # file name the pipeline expects; content is Sparkov

    # self-checks
    assert tx["id_transaction"].is_unique and set(tx["id_client"]) == set(clients["id_client"])
    assert tx["ville"].str.encode("utf-8").str.len().max() <= 16 and clients["ville"].str.encode("utf-8").str.len().max() <= 16
    days = sorted(pd.to_datetime(tx["ts"]).dt.normalize().unique())
    assert pd.Timestamp(days[round(len(days) * 0.70) + round(len(days) * 0.15)]) == TEST_START
    test = tx[pd.to_datetime(tx["ts"]) >= TEST_START]
    print(f"shift {shift.days} days; {len(tx):,} transactions, {tx.is_fraud.sum():,} frauds, {len(clients)} clients, "
          f"{len(merchants)} merchants, {tx.ts.min()} .. {tx.ts.max()}")
    print(f"test (from {TEST_START.date()}): {len(test):,} rows, {test.is_fraud.sum()} frauds, last day {test.ts.max()[:10]}")
    print(f"payments away from home city: {(tx['ville'] != tx['id_client'].map(clients.set_index('id_client')['ville'])).mean():.1%}")


if __name__ == "__main__":
    main()
