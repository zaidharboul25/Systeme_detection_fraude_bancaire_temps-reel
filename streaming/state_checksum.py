"""SHA-256 of the HBase profils state and of the alert content (timing cells excluded)."""

import hashlib
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from profile_io import connect

TIMING = {b"score:kafka_ts_ms", b"score:scored_at_ms", b"score:latency_ms"}
connection = connect()


def digest(table, skip_rows=(), skip_cells=()):
    h, n = hashlib.sha256(), 0
    for key, cells in connection.table(table).scan():
        if key in skip_rows:
            continue
        h.update(key)
        for column in sorted(cells):
            if column not in skip_cells:
                h.update(column)
                h.update(cells[column])
        n += 1
    return h.hexdigest(), n


p_hash, p_rows = digest("profils", skip_rows={b"_batch_marker"})
a_hash, a_rows = digest("alertes", skip_cells=TIMING)
print(f"profils rows={p_rows} sha256={p_hash}")
print(f"alertes rows={a_rows} sha256(without timing cells)={a_hash}")
