#!/usr/bin/env python3
"""Stand-in for the datasets that are not in Git (data/raw/README.md), following docs/schema.md section 1.

Same columns, row counts, fraud count and defect counts as the originals, but NOT the original rows:
model metrics obtained with it cannot be compared with docs/model_metrics.md. Refuses to overwrite files.
Usage: python generator/make_sample_data.py
"""

from __future__ import annotations

import csv
import json
import math
import random
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

RAW = Path(__file__).resolve().parents[1] / "data" / "raw"
N_TX, N_FRAUD, N_SALE, SEED = 50_000, 750, 10_000, 2026
COLUMNS = ["id_transaction", "ts", "id_client", "id_commercant", "categorie", "montant", "canal", "ville", "pays",
           "type_carte", "is_fraud"]
CITIES = ["Casablanca", "Rabat", "Marrakech", "Agadir", "Tanger", "Tétouan", "Oujda", "Fès"]
# categorie: (share of transactions, median amount)
CATEGORIES = {"restauration": (19, 85), "alimentation": (18, 65), "carburant": (11, 85), "vetements": (10.5, 150),
              "services": (10.5, 140), "retrait_distributeur": (9, 280), "electronique": (9, 1050), "sante": (8.6, 100),
              "jeux_en_ligne": (2.4, 75), "voyage": (2, 1400)}
SEGMENTS = {"standard": (58, 1.0), "premium": (17, 1.9), "jeune": (15, 0.75), "senior": (10, 0.9)}
HOURS = [1, .6, .4, .25, .25, .6] + [2, 4, 5, 6, 6, 6, 7, 6, 5, 5, 6, 7, 8, 8, 7, 5, 4, 2]  # weight of hours 0..23


def build(rng: random.Random):
    clients = [{"id_client": f"C{i:06d}", "ville": rng.choice(CITIES),
                "segment": rng.choices(list(SEGMENTS), [s[0] for s in SEGMENTS.values()])[0],
                "date_inscription": (date(2015, 1, 1) + timedelta(days=rng.randrange(3900))).isoformat(),
                "age": rng.randint(18, 80)} for i in range(1, 5001)]
    merchants = [{"id_commercant": f"M{i:05d}", "ville": rng.choice(CITIES),
                  "categorie": list(CATEGORIES)[i % 10] if i <= 50 else
                  rng.choices(list(CATEGORIES), [c[0] for c in CATEGORIES.values()])[0]} for i in range(1, 801)]
    by_cat = {c: [m["id_commercant"] for m in merchants if m["categorie"] == c] for c in CATEGORIES}
    start = datetime(2026, 1, 1)

    def tx(client, fraud: str | None = None, when: datetime | None = None) -> dict:
        cat = rng.choices(list(CATEGORIES), [c[0] for c in CATEGORIES.values()])[0]
        merchant = rng.choice(by_cat[cat])
        hour = rng.choices(range(24), HOURS)[0]
        amount = rng.lognormvariate(math.log(CATEGORIES[cat][1] * SEGMENTS[client["segment"]][1]), 0.9)
        away, canal = rng.random() < 0.055, rng.choices(["carte_presente", "en_ligne", "mobile"], [44, 30, 26])[0]
        country = rng.choices(["MA", "FR", "ES", "TR", "AE", "US"], [92.6, 2.7, 1.7, 1.2, 1.2, .6])[0]
        if cat == "retrait_distributeur":
            canal = "distributeur"
        if fraud == "night":
            hour, canal, amount = rng.randrange(5), "en_ligne", amount * rng.uniform(1.5, 5)
        elif fraud == "amount":
            amount *= rng.uniform(4, 12)
        elif fraud == "travel":
            away, country, amount = True, rng.choice(["FR", "ES", "TR", "AE", "US"]), amount * rng.uniform(1, 4)
        elif fraud == "category":  # categorie overridden without changing the merchant, as in the original generator
            cat = rng.choice([c for c in ("electronique", "voyage", "jeux_en_ligne", "retrait_distributeur") if c != cat])
            amount = rng.lognormvariate(math.log(CATEGORIES[cat][1]), 0.6)
        elif fraud == "burst":
            canal, away, amount = "en_ligne", rng.random() < 0.8, rng.uniform(1, 25)
        when = when or start + timedelta(days=rng.randrange(181), hours=hour, seconds=rng.randrange(3600))
        return {"id_transaction": str(uuid.UUID(int=rng.getrandbits(80))), "ts": when.isoformat(),
                "id_client": client["id_client"], "id_commercant": merchant, "categorie": cat,
                "montant": round(min(max(amount, 1.0 if fraud else 5.0), 30000.0), 2), "canal": canal,
                "ville": rng.choice([c for c in CITIES if c != client["ville"]]) if away else client["ville"],
                "pays": country, "type_carte": rng.choices(["debit", "credit", "prepayee"], [70, 24, 6])[0],
                "is_fraud": int(fraud is not None)}

    rows = [tx(rng.choice(clients)) for _ in range(N_TX - N_FRAUD)]
    for kind, count in (("night", 150), ("amount", 98), ("travel", 70), ("category", 282)):
        rows += [tx(rng.choice(clients), kind) for _ in range(count)]
    for client in rng.sample(clients, 15):  # 15 bursts x 10 small online payments, 16 s apart
        t = start + timedelta(days=rng.randrange(181), seconds=rng.randrange(25_000, 80_000))
        rows += [tx(client, "burst", t + timedelta(seconds=16 * i)) for i in range(10)]
    rows.sort(key=lambda r: (r["ts"], r["id_transaction"]))
    return clients, merchants, rows


def build_sale(rng: random.Random, rows: list[dict]):
    """9,700 clean rows re-emitted with a space in ts: 300 get one defect, 300 valid ones are duplicated."""
    sample = rows[:N_SALE - 300]
    bad = rng.sample(range(len(sample)), 300)
    defect = dict(zip(bad, ["ville"] * 100 + ["montant"] * 100 + ["json"] * 50 + ["ts"] * 50))
    lines, labels = [], []
    for i, row in enumerate(sample):
        payload = {k: row[k] for k in COLUMNS[:-1]}
        payload["ts"] = payload["ts"].replace("T", " ")
        if defect.get(i) == "ville":
            del payload["ville"]
        elif defect.get(i) == "montant":
            payload["montant"] = -payload["montant"]
        elif defect.get(i) == "ts":
            payload["ts"] = "NOT_A_TIMESTAMP"
        text = json.dumps(payload, ensure_ascii=False)
        lines.append(text[:len(text) // 2] if defect.get(i) == "json" else text)
        labels.append((row["id_transaction"], row["is_fraud"]))
    for i in sorted(rng.sample([i for i in range(len(sample)) if i not in defect], 300), reverse=True):
        at = min(len(lines), i + rng.randint(2, 20))
        lines.insert(at, lines[i])
        labels.insert(at, labels[i])
    return lines, labels


def write_csv(path: Path, columns: list[str], rows) -> None:
    with path.open("w", newline="\n", encoding="utf-8") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(columns)
        writer.writerows(rows)


def main() -> None:
    names = ("clients.csv", "commercants.csv", "transactions_50000.csv", "transactions_sale.jsonl", "labels_sale.csv")
    present = [n for n in names if (RAW / n).exists()]
    if present:
        raise SystemExit(f"data/raw already contains {present}; nothing written.")
    rng = random.Random(SEED)
    clients, merchants, rows = build(rng)
    lines, labels = build_sale(rng, rows)
    assert len(rows) == N_TX and sum(r["is_fraud"] for r in rows) == N_FRAUD
    assert len({r["id_transaction"] for r in rows}) == N_TX and len(lines) == len(labels) == N_SALE
    for name, cols, data in (("clients.csv", ["id_client", "ville", "segment", "date_inscription", "age"], clients),
                             ("commercants.csv", ["id_commercant", "categorie", "ville"], merchants),
                             ("transactions_50000.csv", COLUMNS, rows)):
        write_csv(RAW / name, cols, ([r[c] for c in cols] for r in data))
    write_csv(RAW / "labels_sale.csv", ["id_transaction", "is_fraud"], labels)
    (RAW / "transactions_sale.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(f"STAND-IN data written to {RAW}: {N_TX} transactions ({N_FRAUD} frauds), {N_SALE} noisy lines")


if __name__ == "__main__":
    main()
