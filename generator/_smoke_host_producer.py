#!/usr/bin/env python3
"""
Host-side smoke test for Step 1 gap verification:
(3a) Publishes 5 JSON messages from the HOST to Kafka EXTERNAL listener (localhost:9092).
(3d) Connects from the HOST to HBase Thrift (localhost:9090) and prints table list.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone

import happybase
from kafka import KafkaProducer


def publish_five_messages(bootstrap: str = "localhost:9092", topic: str = "transactions") -> None:
    producer = KafkaProducer(
        bootstrap_servers=[bootstrap],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    for i in range(1, 6):
        client_id = f"C00000{i}"
        payload = {
            "id_transaction": f"smoke-tx-000{i}",
            "ts": now_iso,
            "id_client": client_id,
            "id_commercant": f"M0000{i}",
            "categorie": "alimentation",
            "montant": round(25.5 * i, 2),
            "canal": "mobile",
            "ville": "Casablanca",
            "pays": "MA",
            "type_carte": "debit",
        }
        meta = producer.send(topic, key=client_id, value=payload).get(timeout=10)
        print(
            f"[HOST->KAFKA] sent {payload['id_transaction']} key={client_id} "
            f"-> topic={meta.topic} partition={meta.partition} offset={meta.offset}"
        )
    producer.flush()
    producer.close()


def check_host_happybase(host: str = "localhost", port: int = 9090) -> None:
    conn = happybase.Connection(host=host, port=port, timeout=10000)
    conn.open()
    tables = [t.decode("utf-8") for t in conn.tables()]
    print(f"[HOST->HBASE THRIFT] tables on {host}:{port} -> {tables}")
    conn.close()


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "all"
    if mode in ("all", "kafka"):
        publish_five_messages()
    if mode in ("all", "hbase"):
        check_host_happybase()
