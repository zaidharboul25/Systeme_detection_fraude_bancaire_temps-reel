"""Transaction simulator: new payments for the real Kaggle clients, sent to Kafka `transactions` for the live scorer.

Every simulated payment has an id starting with SIM- and "simulated": true, so it never enters the evaluation
(replay_labels.csv holds only replayed ids, and the dashboard's check page skips SIM- ids). Timestamps are the
current time, later than all replayed data, so the scorer's per-client time order holds. After simulating, run
hbase/reset_state.sh before a new replay (the replay's older timestamps would be out of order for those clients).

Automatic mode (also started from the dashboard's "Simulate payments" page):
  python3 generator/simulate.py --bootstrap kafka:29092 --rate 2 --fraud-share 0.1 [--minutes 10]
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import time
import uuid
from datetime import datetime
from pathlib import Path

RAW = Path(__file__).resolve().parents[1] / "data" / "raw"
ONLINE = {"grocery_net", "misc_net", "shopping_net"}
FRAUD_CATEGORIES = ["shopping_net", "misc_net", "grocery_pos", "shopping_pos"]  # most frequent fraud categories in Sparkov


def load_world() -> dict:
    """Per client: home city, home position, past payments (category, amount, merchant, city, position)."""
    home = {r["id_client"]: r for r in csv.DictReader((RAW / "clients_xgb.csv").open(encoding="utf-8"))}
    city = {r["id_client"]: r["ville"] for r in csv.DictReader((RAW / "clients.csv").open(encoding="utf-8"))}
    past: dict[str, list] = {}
    places: dict[str, list] = {}  # city -> [lat sum, long sum, count]
    for r in csv.DictReader((RAW / "transactions_50000.csv").open(encoding="utf-8")):
        if r["is_fraud"] == "1":
            continue  # normal payments only: they define what "usual" looks like
        item = (r["categorie"], float(r["montant"]), r["id_commercant"], r["ville"], float(r["merch_lat"]), float(r["merch_long"]))
        mine = past.setdefault(r["id_client"], [])
        mine.append(item)
        if len(mine) > 400:  # rows are in time order: keep the client's last 400 (memory, 999 clients)
            del mine[:100]
        acc = places.setdefault(r["ville"], [0.0, 0.0, 0])
        acc[0], acc[1], acc[2] = acc[0] + item[4], acc[1] + item[5], acc[2] + 1
    centre = {v: (a[0] / a[2], a[1] / a[2]) for v, a in places.items()}
    return {"home": home, "city": city, "past": past, "places": centre, "clients": sorted(past)}


def payment(world: dict, client: str, category: str, amount: float, place: str) -> dict:
    """One payment message, same fields as the replay plus the shop position and the simulated flag."""
    lat, lon = world["places"].get(place) or (float(world["home"][client]["lat"]), float(world["home"][client]["long"]))
    shops = [p[2] for p in world["past"].get(client, []) if p[0] == category]
    return {
        "id_transaction": "SIM-" + uuid.uuid4().hex[:20], "ts": datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        "id_client": client, "id_commercant": random.choice(shops) if shops else "M00001", "categorie": category,
        "montant": round(float(amount), 2), "canal": "en_ligne" if category in ONLINE else "carte_presente",
        "ville": place, "pays": "US", "type_carte": "credit", "merch_lat": round(lat, 6), "merch_long": round(lon, 6),
        "simulated": True,
    }


def normal_payment(world: dict) -> dict:
    """A payment that looks like the client's own history: one of their past purchases, amount varied by +-20 %."""
    client = random.choice(world["clients"])
    cat, amt, _, ville, _, _ = random.choice(world["past"][client])
    return payment(world, client, cat, amt * random.uniform(0.8, 1.2), ville)


def fraud_like_payment(world: dict) -> dict:
    """What Sparkov frauds look like: a large online or card purchase in a city the client never used."""
    client = random.choice(world["clients"])
    used = {p[3] for p in world["past"][client]}
    far = random.choice([v for v in world["places"] if v not in used] or list(world["places"]))
    cat = random.choice(FRAUD_CATEGORIES)
    amount = random.uniform(250, 1100) if cat.endswith("_net") or cat == "shopping_pos" else random.uniform(250, 400)
    return payment(world, client, cat, amount, far)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:29092")
    ap.add_argument("--topic", default="transactions")
    ap.add_argument("--rate", type=float, default=2.0, help="payments per second")
    ap.add_argument("--fraud-share", type=float, default=0.1, help="share of fraud-like payments, 0..1")
    ap.add_argument("--minutes", type=float, default=0, help="stop after this long; 0 = until stopped")
    a = ap.parse_args()
    from kafka import KafkaProducer
    producer = KafkaProducer(bootstrap_servers=[a.bootstrap], key_serializer=str.encode,
                             value_serializer=lambda v: json.dumps(v).encode())
    world = load_world()
    end = time.time() + a.minutes * 60 if a.minutes else float("inf")
    sent = frauds = 0
    while time.time() < end:
        fraud = random.random() < a.fraud_share
        p = fraud_like_payment(world) if fraud else normal_payment(world)
        producer.send(a.topic, key=p["id_client"], value=p)
        sent, frauds = sent + 1, frauds + fraud
        if sent % 50 == 0:
            print(f"[simulate] sent={sent} fraud_like={frauds}", flush=True)
        time.sleep(1 / a.rate)
    producer.flush()
    print(f"[simulate] DONE sent={sent} fraud_like={frauds}", flush=True)


if __name__ == "__main__":
    main()
