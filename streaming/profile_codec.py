"""Pure encode/decode between engine state dicts and HBase `profils` cells (see docs/profils_schema.md).

Fixed-width big-endian numbers; amounts are integer cents except the running Hive-compatible double sum.
"""

from __future__ import annotations

import struct

from feature_engine import RECENT_CAP, RECENT_IDS_CAP, empty_state

CITY_WIDTH = 16
_ENTRY = struct.Struct(f">q{CITY_WIDTH}s")
_Q = struct.Struct(">q")
_LAST5 = struct.Struct(">5q")
_AGE = struct.Struct(">i")
_D = struct.Struct(">d")

REF_COLUMNS = (b"ref:ville", b"ref:segment", b"ref:date_inscription", b"ref:age")
STATS_COLUMNS = (
    b"stats:tx_count",
    b"stats:total_montant",
    b"stats:last_ts",
    b"stats:last_ville",
    b"stats:last5_cents",
    b"stats:recent24h",
    b"stats:recent_ids",
)
ALL_COLUMNS = REF_COLUMNS + STATS_COLUMNS


def _city(value: str) -> bytes:
    raw = value.encode("utf-8")
    if len(raw) > CITY_WIDTH:
        raise ValueError(f"city {value!r} exceeds {CITY_WIDTH} UTF-8 bytes")
    return raw


def encode_ref(ref: dict) -> dict:
    date_inscription = ref["date_inscription"]
    if len(date_inscription) != 10:
        raise ValueError(f"date_inscription must be YYYY-MM-DD, got {date_inscription!r}")
    return {
        b"ref:ville": ref["ville"].encode("utf-8"),
        b"ref:segment": ref["segment"].encode("utf-8"),
        b"ref:date_inscription": date_inscription.encode("ascii"),
        b"ref:age": _AGE.pack(int(ref["age"])),
    }


def encode_stats(state: dict) -> dict:
    last5 = state["last5"]
    recent = state["recent"][-RECENT_CAP:]
    return {
        b"stats:tx_count": _Q.pack(state["tx_count"]),
        b"stats:total_montant": _D.pack(state["total_montant"]),
        b"stats:last_ts": _Q.pack(state["last_ts"]),
        b"stats:last_ville": _city(state["last_ville"]),
        b"stats:last5_cents": _LAST5.pack(*([0] * (5 - len(last5)) + list(last5))),
        b"stats:recent24h": b"".join(_ENTRY.pack(ts, _city(city)) for ts, city in recent),
        b"stats:recent_ids": b"".join(_Q.pack(h) for h in state["recent_ids"][-RECENT_IDS_CAP:]),
    }


def encode_state(state: dict) -> dict:
    cells = encode_ref(state["ref"])
    cells.update(encode_stats(state))
    return cells


def decode_state(cells: dict) -> dict:
    """Cells as returned by happybase (keys like b'ref:ville'); missing stats mean a cold-start client."""
    if b"ref:ville" not in cells:
        raise ValueError("profile row has no ref cells")
    state = empty_state(
        {
            "ville": cells[b"ref:ville"].decode("utf-8"),
            "segment": cells[b"ref:segment"].decode("utf-8"),
            "date_inscription": cells[b"ref:date_inscription"].decode("ascii"),
            "age": _AGE.unpack(cells[b"ref:age"])[0],
        }
    )
    if b"stats:tx_count" not in cells:
        return state
    count = _Q.unpack(cells[b"stats:tx_count"])[0]
    state["tx_count"] = count
    state["total_montant"] = _D.unpack(cells[b"stats:total_montant"])[0]
    state["last_ts"] = _Q.unpack(cells[b"stats:last_ts"])[0]
    state["last_ville"] = cells[b"stats:last_ville"].decode("utf-8")
    state["last5"] = list(_LAST5.unpack(cells[b"stats:last5_cents"]))[5 - min(count, 5):]
    blob = cells[b"stats:recent24h"]
    state["recent"] = [
        (ts, city.rstrip(b"\x00").decode("utf-8")) for ts, city in _ENTRY.iter_unpack(blob)
    ]
    blob = cells.get(b"stats:recent_ids", b"")
    state["recent_ids"] = [h for (h,) in _Q.iter_unpack(blob)]
    return state
