"""Spark/HBase glue shared by hbase/bootstrap_profiles.py and streaming/parity_check.py."""

from __future__ import annotations

import happybase
from pyspark.sql import types as T

from profile_codec import STATS_COLUMNS, decode_state, encode_state

HDFS = "hdfs://namenode:9000"
CLIENTS_PATH = f"{HDFS}/datalake/raw/clients/clients.csv"
SILVER_PATH = f"{HDFS}/datalake/silver/transactions/*/*"
HBASE_HOST = "hbase"
HBASE_PORT = 9090
TABLE = "profils"

SILVER_SCHEMA = T.StructType(
    [T.StructField(name, T.StringType()) for name in (
        "id_transaction", "ts", "id_client", "id_commercant", "categorie", "montant", "canal", "ville",
        "pays", "type_carte", "ville_client", "segment_client", "date_inscription", "age_client",
        "categorie_commercant", "ville_commercant", "tx_in_minute", "is_burst", "day_dir",
    )]
)
TX_FIELDS = ("id_transaction", "ts", "id_client", "categorie", "montant", "canal", "ville", "pays", "type_carte")


def connect():
    return happybase.Connection(HBASE_HOST, port=HBASE_PORT, timeout=60000)


def read_clients(spark) -> dict:
    rows = spark.read.option("header", "true").csv(CLIENTS_PATH).collect()
    return {
        r["id_client"]: {
            "ville": r["ville"],
            "segment": r["segment"],
            "date_inscription": r["date_inscription"],
            "age": int(r["age"]),
        }
        for r in rows
    }


def read_silver(spark, first_day=None, last_day=None, clients=None) -> list:
    """Clean transactions as engine-input dicts, sorted by (ts, id_transaction). Days are YYYY-MM-DD, inclusive."""
    frame = spark.read.option("sep", "\t").schema(SILVER_SCHEMA).csv(SILVER_PATH)
    day = frame["ts"].substr(1, 10)
    if first_day:
        frame = frame.filter(day >= first_day)
    if last_day:
        frame = frame.filter(day <= last_day)
    if clients is not None:  # a chunk of clients: the whole history of 999 clients does not fit the 2 GB driver
        frame = frame.filter(frame["id_client"].isin(list(clients)))
    txs = []
    for r in frame.select(*TX_FIELDS).collect():
        d = r.asDict()
        d["montant"] = float(d["montant"])
        txs.append(d)
    txs.sort(key=lambda t: (t["ts"], t["id_transaction"]))
    return txs


def load_states(table, clients) -> dict:
    states = {}
    for key in clients:
        cells = table.row(key.encode(), columns=[b"ref", b"stats"])
        if cells:
            states[key] = decode_state(cells)
    return states


def put_states(table, states: dict) -> None:
    with table.batch(batch_size=500) as batch:
        for client, state in states.items():
            batch.put(client.encode(), encode_state(state))


def snapshot_rows(table, clients) -> dict:
    """Raw cells of the given rows, to restore HBase after a destructive replay."""
    return {c: table.row(c.encode(), columns=[b"ref", b"stats"]) for c in clients}


def restore_rows(table, snapshot: dict) -> None:
    with table.batch(batch_size=500) as batch:
        for client, cells in snapshot.items():
            if b"stats:tx_count" in cells:
                batch.put(client.encode(), cells)
            else:
                batch.delete(client.encode(), columns=[c.decode() for c in STATS_COLUMNS])
