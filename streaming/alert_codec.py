"""Pure row keys and cells for HBase `alertes` / `alertes_live` (see docs/alertes_schema.md)."""

from __future__ import annotations

import struct

REVERSE_BASE = 9999999999999
_Q = struct.Struct(">q")
_D = struct.Struct(">d")


def reversed_ms(epoch_ms: int) -> str:
    value = REVERSE_BASE - int(epoch_ms)
    if not 0 <= value <= REVERSE_BASE:
        raise ValueError(f"epoch_ms out of range: {epoch_ms}")
    return f"{value:013d}"


def alert_key(id_client: str, payload_epoch_s: int, id_transaction: str) -> bytes:
    return f"{id_client}#{reversed_ms(payload_epoch_s * 1000)}#{id_transaction}".encode("utf-8")


def live_key(scored_at_ms: int, id_transaction: str) -> bytes:
    return f"{reversed_ms(scored_at_ms)}#{id_transaction}".encode("utf-8")


def severity(proba: float, high_severity_threshold: float) -> str:
    return "high" if proba >= high_severity_threshold else "alert"


def alert_cells(tx: dict, proba: float, threshold: float, high_threshold: float,
                kafka_ts_ms: int, scored_at_ms: int) -> dict:
    return {
        b"tx:id_transaction": tx["id_transaction"].encode("utf-8"),
        b"tx:id_client": tx["id_client"].encode("utf-8"),
        b"tx:montant_cents": _Q.pack(int(round(float(tx["montant"]) * 100))),
        b"tx:categorie": tx["categorie"].encode("utf-8"),
        b"tx:canal": tx["canal"].encode("utf-8"),
        b"tx:ville": tx["ville"].encode("utf-8"),
        b"tx:pays": tx["pays"].encode("utf-8"),
        b"tx:ts": tx["ts"].encode("utf-8"),
        b"score:proba": _D.pack(proba),
        b"score:severity": severity(proba, high_threshold).encode("ascii"),
        b"score:threshold": _D.pack(threshold),
        b"score:kafka_ts_ms": _Q.pack(int(kafka_ts_ms)),
        b"score:scored_at_ms": _Q.pack(int(scored_at_ms)),
        b"score:latency_ms": _Q.pack(int(scored_at_ms) - int(kafka_ts_ms)),
    }


def decode_alert(cells: dict) -> dict:
    out = {}
    for key, value in cells.items():
        family, name = key.decode().split(":")
        if name in ("montant_cents", "kafka_ts_ms", "scored_at_ms", "latency_ms"):
            out[name] = _Q.unpack(value)[0]
        elif name in ("proba", "threshold"):
            out[name] = _D.unpack(value)[0]
        else:
            out[name] = value.decode("utf-8")
    return out
