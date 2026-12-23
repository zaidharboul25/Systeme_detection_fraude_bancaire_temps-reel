"""Data access for the dashboard (HBase Thrift, Hive, local eval files). No Streamlit import: importable and testable.

Hot-path reads never scan a whole table: `alertes_live` is keyed by reversed scored_at_ms, so a scan from the start
returns the newest alerts first and is stopped by `limit` or by `row_stop`.
"""

from __future__ import annotations

import csv
import functools
import json
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any

import happybase

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "streaming"))

from alert_codec import decode_alert, reversed_ms  # noqa: E402  (pure struct/str helpers)

HBASE_HOST = os.environ.get("HBASE_HOST", "localhost")
HBASE_PORT = int(os.environ.get("HBASE_PORT", "9090"))
HIVE_HOST = os.environ.get("HIVE_HOST", "localhost")
HIVE_PORT = int(os.environ.get("HIVE_PORT", "10000"))
EVAL_DIR = ROOT / "data" / "eval"
# what the data is in: the generated data is Moroccan (MAD); the Kaggle Sparkov run sets USD / US
CURRENCY = os.environ.get("FRAUD_CURRENCY", "MAD")
HOME_COUNTRY = os.environ.get("FRAUD_HOME_COUNTRY", "MA")
LIVE_TABLE, ALERT_TABLE, STATE_TABLE = "alertes_live", "alertes", "profils"
MARKER_ROW = b"_batch_marker"
SEVERITY_BADGE = {"high": "🔴 HIGH", "alert": "🟠 ALERT"}
REJECT_REASONS = ("invalid_json", "bad_field", "unknown_client", "out_of_order", "duplicate")
LIVE_COLUMNS = [b"tx", b"score"]


class _Table:
    def __init__(self, owner: "Hbase", name: str):
        self.owner, self.name = owner, name

    def _call(self, method: str, *args, **kwargs):
        return self.owner.call(self.name, method, *args, **kwargs)

    def scan(self, **kwargs):  # materialised: every scan of the dashboard is bounded (limit / row_stop / prefix)
        return self._call("scan", **kwargs)

    def row(self, *args, **kwargs):
        return self._call("row", *args, **kwargs)


class Hbase:
    """happybase handle that reconnects once when the Thrift socket died (HBase restart, idle drop)."""

    def __init__(self, host: str, port: int):
        self.host, self.port, self._conn = host, port, None
        self._lock = threading.Lock()  # one Thrift socket shared by all sessions/threads

    def close(self) -> None:
        try:
            if self._conn is not None:
                self._conn.close()
        except Exception:
            pass
        self._conn = None

    def call(self, table: str, method: str, *args, **kwargs):
        with self._lock:
            for attempt in (1, 2):
                try:
                    if self._conn is None:
                        self._conn = happybase.Connection(host=self.host, port=self.port, timeout=8000)
                    result = getattr(self._conn.table(table), method)(*args, **kwargs)
                    return list(result) if method == "scan" else result
                except Exception:
                    self.close()
                    if attempt == 2:
                        raise

    def table(self, name: str) -> _Table:
        return _Table(self, name)


def connect(host: str = HBASE_HOST, port: int = HBASE_PORT) -> Hbase:
    return Hbase(host, port)


def _alert_row(key: bytes, cells: dict) -> dict[str, Any]:
    row = decode_alert(cells)
    row["row_key"] = key.decode()
    row["badge"] = SEVERITY_BADGE.get(row.get("severity", ""), row.get("severity", ""))
    row["montant_mad"] = row["montant_cents"] / 100
    return row


def latest_alerts(conn: Hbase, limit: int = 50, severity: str = "high") -> list[dict[str, Any]]:
    """Newest `limit` alerts of the live feed; severity 'high' filters server-side, 'all' does not."""
    kwargs: dict[str, Any] = {"columns": LIVE_COLUMNS, "limit": limit}
    if severity != "all":
        kwargs["filter"] = f"SingleColumnValueFilter('score','severity',=,'binary:{severity}',true,true)"
    table = conn.table(LIVE_TABLE)
    return [_alert_row(k, c) for k, c in table.scan(**kwargs)]


def alerts_since(conn: Hbase, since_ms: int) -> list[dict[str, Any]]:
    """Alerts whose scored_at_ms > since_ms (the scan stops at the time boundary; only 3 cells are read)."""
    table = conn.table(LIVE_TABLE)
    stop = f"{reversed_ms(since_ms)}#".encode()
    cols = [b"score:latency_ms", b"score:severity", b"score:scored_at_ms"]
    return [decode_alert(c) for _, c in table.scan(columns=cols, row_stop=stop)]


def percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(q * (len(ordered) - 1))))]


def start_offsets() -> dict[str, int]:
    path = EVAL_DIR / "scorer_start_offsets.json"
    return {k: int(v) for k, v in json.loads(path.read_text())["transactions"].items()} if path.exists() else {}


def scorer_metrics(conn: Hbase) -> dict[str, Any]:
    """Cumulative counters written by the scorer in the batch marker row (same HBase put as the profils state)."""
    cells = conn.table(STATE_TABLE).row(MARKER_ROW, columns=[b"stats:metrics"])
    if b"stats:metrics" not in cells:
        return {"rows_in": 0, "scored": 0, "alerts": 0, "rejects": {}, "duplicates_dropped": 0, "batches": 0, "updated_ms": 0}
    m = json.loads(cells[b"stats:metrics"])
    start = start_offsets()
    consumed = sum(m["max_offset"][p] + 1 - start.get(p, 0) for p in m.get("max_offset", {}))
    m["duplicates_dropped"] = max(0, consumed - m["rows_in"])  # dropped by the watermark dedupe, never seen by foreachBatch
    return m


def kpis(conn: Hbase, now_ms: int | None = None) -> dict[str, Any]:
    now_ms = now_ms or int(time.time() * 1000)
    recent = alerts_since(conn, now_ms - 5 * 60 * 1000)
    lat = [r["latency_ms"] for r in recent]
    last_min = [r for r in recent if r["scored_at_ms"] > now_ms - 60_000]
    m = scorer_metrics(conn)
    return {
        "alerts_per_min": len(last_min), "alerts_5min": len(recent), "p50_ms": percentile(lat, 0.5),
        "p95_ms": percentile(lat, 0.95), "scored": m["scored"], "alerts_total": m["alerts"], "rows_in": m["rows_in"],
        "rejects": {r: m["rejects"].get(r, 0) for r in REJECT_REASONS if r != "duplicate"}
        | {"duplicate": m["rejects"].get("duplicate", 0) + m["duplicates_dropped"]},
    }


def client_history(conn: Hbase, id_client: str, limit: int = 50) -> list[dict[str, Any]]:
    """Prefix scan of `alertes`: one client's alerts, newest first (reversed_ts in the key)."""
    table = conn.table(ALERT_TABLE)
    return [_alert_row(k, c) for k, c in table.scan(row_prefix=f"{id_client}#".encode(), columns=LIVE_COLUMNS, limit=limit)]


# ---------------------------------------------------------------- Hive (pyhive over pure-sasl)
def hive_query(sql: str, database: str = "fraud_dw") -> list[dict[str, Any]]:
    from pyhive import hive

    conn = hive.Connection(host=HIVE_HOST, port=HIVE_PORT, username="hive", auth="NONE", database=database)
    try:
        cur = conn.cursor()
        cur.execute(sql)
        names = [d[0].split(".")[-1] for d in cur.description]
        return [dict(zip(names, row)) for row in cur.fetchall()]
    finally:
        conn.close()


HIVE_INDICATORS = {
    "volume_per_day": "SELECT day, count(*) AS tx_count, round(sum(montant), 0) AS total_montant FROM silver_transactions "
                      "WHERE day >= '2026-06-04' GROUP BY day ORDER BY day",
    "volume_per_category": "SELECT categorie, count(*) AS tx_count, round(avg(montant), 2) AS avg_montant "
                           "FROM silver_transactions GROUP BY categorie ORDER BY tx_count DESC",
    "night_share": "SELECT canal, count(*) AS total_tx, round(sum(CASE WHEN (hour(cast(ts AS timestamp)) >= 22 OR hour(cast(ts AS timestamp)) < 6) "
                   "THEN 1 ELSE 0 END) * 100.0 / count(*), 2) AS night_pct FROM silver_transactions GROUP BY canal "
                   "ORDER BY night_pct DESC",
    "top_alert_clients": "SELECT id_client, count(*) AS alerts, sum(CASE WHEN severity = 'high' THEN 1 ELSE 0 END) AS high_alerts, "
                         "cast(sum(montant_mad) AS decimal(14,2)) AS total_mad FROM alertes_v GROUP BY id_client "
                         "ORDER BY alerts DESC, id_client LIMIT 10",
}


HIVE_CACHE = EVAL_DIR / "hive_indicators.json"  # last successful load, shown while Hive is stopped to save memory


def hive_indicators() -> dict[str, list[dict[str, Any]]]:
    out = {name: hive_query(sql) for name, sql in HIVE_INDICATORS.items()}
    try:
        HIVE_CACHE.write_text(json.dumps(out, default=str))
    except OSError:  # read-only checkout: live results still shown
        pass
    return out


def saved_hive_indicators() -> tuple[dict[str, list[dict[str, Any]]], float] | None:
    return (json.loads(HIVE_CACHE.read_text()), HIVE_CACHE.stat().st_mtime) if HIVE_CACHE.exists() else None


# ---------------------------------------------------------------- evaluation (labels / injected frauds, local files)
def injected_frauds() -> list[dict[str, str]]:
    path = EVAL_DIR / "injected_fraud_ids.csv"
    return list(csv.DictReader(path.open(encoding="utf-8"))) if path.exists() else []


def injected_detected(conn: Hbase, injected: list[dict[str, str]] | None = None) -> tuple[int, int]:
    """(detected, total) injected frauds: one bounded prefix scan per injected client in `alertes`."""
    injected = injected_frauds() if injected is None else injected
    by_client: dict[str, set[str]] = {}
    for row in injected:
        by_client.setdefault(row["id_client"], set()).add(row["id_transaction"])
    table = conn.table(ALERT_TABLE)
    hit = 0
    for client, ids in by_client.items():
        found = {cells[b"tx:id_transaction"].decode() for _, cells in
                 table.scan(row_prefix=f"{client}#".encode(), columns=[b"tx:id_transaction"], limit=500)
                 if b"tx:id_transaction" in cells}
        hit += len(ids & found)
    return hit, len(injected)


def alert_precision(conn: Hbase) -> dict[str, int]:
    """TP/FP of all alerts against data/eval/replay_labels.csv (full scan of `alertes`: evaluation tab only, cached)."""
    path = EVAL_DIR / "replay_labels.csv"
    labels = {r["id_transaction"]: int(r["is_fraud"]) for r in csv.DictReader(path.open(encoding="utf-8"))} if path.exists() else {}
    ids = [dict(c)[b"tx:id_transaction"].decode() for _, c in conn.table(ALERT_TABLE).scan(columns=[b"tx:id_transaction"])]
    ids = [i for i in ids if not i.startswith("SIM-")]  # simulated payments have no ground truth
    tp = sum(1 for i in ids if labels.get(i) == 1)
    return {"alerts": len(ids), "tp": tp, "fp": len(ids) - tp, "frauds_in_labels": sum(labels.values())}


# ---------------------------------------------------------------- plain-language view (client profile, reasons)
RISK_LABEL = {"high": "High", "alert": "Medium"}  # only payments above the model threshold are stored: no "Low" row exists

# Score -> observed fraud rate, measured on the validation days for the active model (ml/model_v2_calibration.json).
# The raw score is not a probability (0.53 is ~4% fraud for this model), so labels follow the measured rate.
def active_model() -> str:
    """The live scorer's model: set by the Demo controls (data/eval/active_model.txt), else FRAUD_MODEL."""
    f = EVAL_DIR / "active_model.txt"
    m = f.read_text().strip() if f.exists() else os.environ.get("FRAUD_MODEL", "rf")
    return m if m in ("rf", "rf24", "xgb") else "rf"


@functools.lru_cache(maxsize=4)
def _bands(model: str) -> list:
    f = ROOT / "models" / model / "calibration.json" if model != "rf" else ROOT / "ml" / "model_v2_calibration.json"
    return json.loads(f.read_text())["bands"] if f.exists() else []


def calibration() -> list:
    return _bands(active_model())


def fraud_chance(score: float) -> float | None:
    """Share of payments that were fraud at this score on the validation days; None without a calibration file."""
    rate = None
    for band in calibration():  # bands are sorted by their lower bound
        if score >= band["from"]:
            rate = band["fraud_rate"]
    return rate


def risk_level(alert: dict[str, Any]) -> str:
    """High: at least half of such payments were fraud; Medium: at least 15%; Low: below. Falls back to the scorer's severity."""
    chance = fraud_chance(alert["proba"]) if calibration() else None
    if chance is None:
        return RISK_LABEL.get(alert.get("severity", ""), alert.get("severity", ""))
    return "High" if chance >= 0.5 else "Medium" if chance >= 0.15 else "Low"


def client_profile(conn: Hbase, id_client: str) -> dict[str, Any] | None:
    """Home city, age, segment and payment summary from `profils` (state after the client's latest payment)."""
    from profile_codec import decode_state

    cells = conn.table(STATE_TABLE).row(id_client.encode("utf-8"))
    if b"ref:ville" not in cells:
        return None
    s = decode_state(cells)
    count = s["tx_count"]
    return {
        "home_city": s["ref"]["ville"], "age": s["ref"]["age"], "segment": s["ref"]["segment"],
        "client_since": s["ref"]["date_inscription"], "payments": count,
        "usual_amount": s["total_montant"] / count if count else None,
        "last_amounts": [c / 100 for c in s["last5"]], "last_city": s["last_ville"] or None,
        "last_ts": s["last_ts"] or None,
    }


def why_flagged(alert: dict[str, Any], profile: dict[str, Any] | None) -> str:
    """Simple checks that stand out for this payment; not the model's own explanation."""
    reasons = []
    if alert.get("pays") and alert["pays"] != HOME_COUNTRY:
        reasons.append(f"paid abroad ({alert['pays']})")
    if profile and alert.get("ville") and alert["ville"] != profile["home_city"]:
        reasons.append(f"away from home city {profile['home_city']}")
    hour = int(str(alert.get("ts", ""))[11:13] or -1) if len(str(alert.get("ts", ""))) >= 13 else -1
    if hour >= 22 or 0 <= hour < 6:
        reasons.append(f"at night ({hour:02d}:00)")
    usual = profile and profile["usual_amount"]
    if usual and alert["montant_mad"] >= 3 * usual:
        reasons.append(f"{alert['montant_mad'] / usual:.0f}x the usual amount")
    if alert.get("canal") == "en_ligne" and reasons:
        reasons.append("online")
    text = ", ".join(reasons)
    return text[0].upper() + text[1:] if reasons else "Unusual mix of details (no single simple rule)"
