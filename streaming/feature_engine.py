"""Pure streaming feature engine for /models/v2 (no Spark, no HBase).

State per client (plain dict):
    ref:   {"ville", "segment", "date_inscription" (YYYY-MM-DD), "age"}
    tx_count, total_montant (running double sum, see prior_avg_amount), last_ts (epoch s), last_ville,
    last5   -> prior amounts in cents, oldest first, at most 5
    recent_ids -> 64-bit hashes of the last RECENT_IDS_CAP processed id_transaction (idempotency)
    recent  -> [(epoch s, ville), ...] oldest first, prior events of the last 24h, at most RECENT_CAP

Transactions of one client must be processed in (ts, id_transaction) order, the
same order as the Hive windows in hive/features_client.hql. Each transaction sees
only the transactions processed before it (strictly past AS-OF).
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
from collections import namedtuple
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from fractions import Fraction

RECENT_CAP = 64
RECENT_IDS_CAP = 64
WINDOW_1H = 3600
WINDOW_24H = 86400
NO_PREV_SECONDS = 999999
_EPOCH = datetime(1970, 1, 1)

FeatureRow = namedtuple("FeatureRow", "id_transaction id_client ts features")


def load_feature_names(metadata_text: str) -> list:
    """Model input list, read from the published /models/v2/metadata.json."""
    names = json.loads(metadata_text)["features"]
    if not names or len(set(names)) != len(names):
        raise ValueError("metadata 'features' must be a non-empty list without duplicates")
    return list(names)


def empty_state(ref: dict) -> dict:
    return {
        "ref": dict(ref),
        "tx_count": 0,
        "total_montant": 0.0,
        "last_ts": 0,
        "last_ville": "",
        "last5": [],
        "recent": [],
        "recent_ids": [],
    }


def id_hash(id_transaction: str) -> int:
    """Signed 64-bit hash of a transaction id (fixed width in HBase; collision odds ~ 1e-17 per pair)."""
    return int.from_bytes(hashlib.blake2b(id_transaction.encode("utf-8"), digest_size=8).digest(), "big", signed=True)


def parse_ts(ts: str) -> datetime:
    return datetime.strptime(ts.replace("T", " "), "%Y-%m-%d %H:%M:%S")


def to_epoch(dt: datetime) -> int:
    return int((dt - _EPOCH).total_seconds())


def to_cents(montant: float) -> int:
    if not (isinstance(montant, (int, float)) and math.isfinite(montant) and montant > 0):
        raise ValueError(f"montant must be a finite number > 0, got {montant!r}")
    return int(round(montant * 100))


def hive_round_float(x: float, scale: int) -> float:
    """Hive ROUND(double, scale): BigDecimal.valueOf(x).setScale(scale, HALF_UP)."""
    return float(Decimal(repr(x)).quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP))


def round_fraction(x: Fraction, scale: int) -> float:
    """Exact HALF_UP rounding of a rational (no binary float error before rounding)."""
    scaled = x * 10**scale
    n = (scaled.numerator * 2 + scaled.denominator) // (scaled.denominator * 2)
    return n / 10**scale


def _hive_dayofweek(d: date) -> int:
    return (d.weekday() + 1) % 7 + 1  # 1=Sunday .. 7=Saturday


def _compute_all(state: dict, tx: dict, epoch: int, dt: datetime) -> dict:
    ref = state["ref"]
    montant = float(tx["montant"])
    cents = to_cents(montant)
    count = state["tx_count"]
    last5 = state["last5"]

    # Hive AVG() accumulates doubles in (ts, id) order and ROUND() sees that double; exact cent sums
    # would round the 555 exact half-way ties of the test period differently from the Hive table.
    prior_avg = hive_round_float(state["total_montant"] / count, 4) if count else 0.0
    if last5:
        avg5_exact = Fraction(sum(last5), len(last5) * 100)
        avg5 = round_fraction(avg5_exact, 4)
        max5 = round_fraction(Fraction(max(last5), 100), 4)
        ratio = hive_round_float(montant / float(avg5_exact), 4)
    else:
        avg5 = max5 = 0.0
        ratio = 1.0

    within_24h = [(ts, city) for ts, city in state["recent"] if 0 < epoch - ts <= WINDOW_24H]
    hour = dt.hour
    return {
        "montant": montant,
        "log_montant": hive_round_float(math.log(1.0 + montant), 6),
        "hour_of_day": hour,
        "day_of_week": _hive_dayofweek(dt.date()),
        "is_night_tx": 1 if 0 <= hour <= 5 else 0,
        "is_foreign_country": 1 if tx["pays"] != "MA" else 0,
        "is_away_from_home_city": 1 if tx["ville"] != ref["ville"] else 0,
        "age_client": int(ref["age"]),
        "account_tenure_days": (dt.date() - date.fromisoformat(ref["date_inscription"])).days,
        "prior_tx_count": count,
        "prior_avg_amount": prior_avg,
        "avg_amount_prev_5": avg5,
        "max_amount_prev_5": max5,
        "amount_to_prev5_ratio": ratio,
        "time_since_prev_tx_sec": epoch - state["last_ts"] if count else NO_PREV_SECONDS,
        "is_city_changed_vs_prev": 1 if count and tx["ville"] != state["last_ville"] else 0,
        "tx_count_prev_1h": sum(1 for ts, _ in within_24h if epoch - ts <= WINDOW_1H),
        "tx_count_prev_24h": len(within_24h),
        "distinct_cities_prev_24h": len({city for _, city in within_24h}),
        "categorie": tx["categorie"],
        "canal": tx["canal"],
        "pays": tx["pays"],
        "type_carte": tx["type_carte"],
        "segment_client": ref["segment"],
        "ville": tx["ville"],
    }


def _advance(state: dict, tx: dict, epoch: int, cents: int) -> None:
    state["tx_count"] += 1
    state["total_montant"] += float(tx["montant"])
    state["last_ts"] = epoch
    state["last_ville"] = tx["ville"]
    state["last5"] = (state["last5"] + [cents])[-5:]
    kept = [(ts, city) for ts, city in state["recent"] if epoch - ts <= WINDOW_24H]
    state["recent"] = (kept + [(epoch, tx["ville"])])[-RECENT_CAP:]
    state["recent_ids"] = (state["recent_ids"] + [id_hash(tx["id_transaction"])])[-RECENT_IDS_CAP:]


def compute_client_features(state: dict, txs: list, feature_names: list):
    """Sequentially score one client's transactions; returns (rows, new_state).

    `txs` must be sorted by (ts, id_transaction). `state` is not modified.
    """
    if not state or "ref" not in state:
        raise ValueError("profile state has no 'ref' data (unknown client)")
    state = copy.deepcopy(state)
    rows = []
    for tx in txs:
        dt = parse_ts(tx["ts"])
        epoch = to_epoch(dt)
        if state["tx_count"] and epoch < state["last_ts"]:
            raise ValueError(
                f"out-of-order transaction {tx['id_transaction']}: ts {tx['ts']} is before the last processed event"
            )
        computed = _compute_all(state, tx, epoch, dt)
        missing = [name for name in feature_names if name not in computed]
        if missing:
            raise KeyError(f"engine cannot compute model inputs listed in metadata: {missing}")
        rows.append(
            FeatureRow(tx["id_transaction"], tx["id_client"], tx["ts"], {n: computed[n] for n in feature_names})
        )
        _advance(state, tx, epoch, to_cents(float(tx["montant"])))
    return rows, state


def process_batch(states: dict, txs: list, feature_names: list):
    """Score a micro-batch: group by client, order by (ts, id_transaction), run sequentially.

    Returns (rows ordered by (ts, id_transaction), {id_client: new_state}); inputs are not modified.
    """
    by_client = {}
    for tx in txs:
        by_client.setdefault(tx["id_client"], []).append(tx)
    rows, new_states = [], {}
    for client, client_txs in by_client.items():
        client_txs.sort(key=lambda t: (to_epoch(parse_ts(t["ts"])), t["id_transaction"]))
        client_rows, new_states[client] = compute_client_features(states.get(client), client_txs, feature_names)
        rows.extend(client_rows)
    rows.sort(key=lambda r: (to_epoch(parse_ts(r.ts)), r.id_transaction))
    return rows, new_states


def _probe_computable() -> frozenset:
    dummy = {
        "id_transaction": "probe", "ts": "2026-01-01 00:00:00", "id_client": "probe", "montant": 1.0,
        "categorie": "c", "canal": "c", "ville": "v", "pays": "MA", "type_carte": "t",
    }
    state = empty_state({"ville": "v", "segment": "s", "date_inscription": "2020-01-01", "age": 30})
    return frozenset(_compute_all(state, dummy, 0, parse_ts(dummy["ts"])))


COMPUTABLE_FEATURES = _probe_computable()

REJECT_REASONS = ("invalid_json", "bad_field", "unknown_client", "out_of_order", "duplicate")


def process_batch_checked(states: dict, txs: list, feature_names: list):
    """Like process_batch, but a bad transaction becomes a reject instead of an exception.

    Returns (rows, new_states, rejects) with rejects = [(tx, reason)], reason in
    unknown_client / duplicate / out_of_order / bad_field. Order of checks per transaction:
    duplicate (id already in the profile or earlier in the batch), out_of_order, then feature errors.
    Inputs are not modified; a rejected transaction never changes any state.
    """
    unknown = [n for n in feature_names if n not in COMPUTABLE_FEATURES]
    if unknown:
        raise KeyError(f"engine cannot compute model inputs listed in metadata: {unknown}")
    by_client = {}
    for tx in txs:
        by_client.setdefault(tx["id_client"], []).append(tx)
    rows, new_states, rejects = [], {}, []
    for client, client_txs in by_client.items():
        base = states.get(client)
        if not base or "ref" not in base:
            rejects.extend((tx, "unknown_client") for tx in client_txs)
            continue
        state = copy.deepcopy(base)
        seen = set(state["recent_ids"])

        def order_key(t):
            try:
                return (to_epoch(parse_ts(t["ts"])), t["id_transaction"])
            except (ValueError, TypeError, KeyError):
                return (-1, str(t.get("id_transaction")))

        for tx in sorted(client_txs, key=order_key):
            digest = id_hash(tx["id_transaction"])
            if digest in seen:
                rejects.append((tx, "duplicate"))
                continue
            try:
                dt = parse_ts(tx["ts"])
                epoch = to_epoch(dt)
                if state["tx_count"] and epoch < state["last_ts"]:
                    rejects.append((tx, "out_of_order"))
                    continue
                computed = _compute_all(state, tx, epoch, dt)
                cents = to_cents(float(tx["montant"]))
            except (ValueError, TypeError, KeyError, ArithmeticError):
                rejects.append((tx, "bad_field"))
                continue
            rows.append(FeatureRow(tx["id_transaction"], tx["id_client"], tx["ts"], {n: computed[n] for n in feature_names}))
            _advance(state, tx, epoch, cents)
            seen.add(digest)
        new_states[client] = state
    rows.sort(key=lambda r: (to_epoch(parse_ts(r.ts)), r.id_transaction))
    return rows, new_states, rejects
