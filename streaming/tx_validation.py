"""Pure validation of one raw Kafka message against the frozen `transactions` schema (docs/schema.md §3)."""

from __future__ import annotations

import json
import math
from datetime import datetime

REQUIRED_STRINGS = (
    "id_transaction", "ts", "id_client", "id_commercant", "categorie", "canal", "ville", "pays", "type_carte",
)


def validate_message(raw: str):
    """Returns (tx, None) for a valid message, else (None, reason) with reason invalid_json or bad_field."""
    try:
        obj = json.loads(raw)
    except (TypeError, ValueError):
        return None, "invalid_json"
    if not isinstance(obj, dict):
        return None, "invalid_json"
    for name in REQUIRED_STRINGS:
        value = obj.get(name)
        if not isinstance(value, str) or not value.strip():
            return None, "bad_field"
    montant = obj.get("montant")
    if isinstance(montant, bool) or not isinstance(montant, (int, float)) or not math.isfinite(montant) or montant <= 0:
        return None, "bad_field"
    try:
        datetime.strptime(obj["ts"].replace("T", " "), "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None, "bad_field"
    tx = {name: obj[name].strip() for name in REQUIRED_STRINGS}
    tx["montant"] = float(montant)
    return tx, None
