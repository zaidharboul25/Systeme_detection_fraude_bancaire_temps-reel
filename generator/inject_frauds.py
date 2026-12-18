"""Send a prepared set of labelled fraud copies without rewriting replay_labels.csv."""

from __future__ import annotations

import argparse
import csv
import time
from pathlib import Path

from kafka import KafkaProducer

from replay import CLEAN_CSV_PATH, row_to_clean_payload

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT / "data" / "eval" / "injected_fraud_ids.csv"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--count", type=int, default=100)
    parser.add_argument("--rate", type=float, default=50.0)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="transactions")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    with args.input.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))[:args.count]
    if len(rows) != args.count:
        raise RuntimeError(f"requested {args.count} fraud copies, found {len(rows)} in {args.input}")
    with CLEAN_CSV_PATH.open(encoding="utf-8", newline="") as stream:
        originals = {row["id_transaction"]: row for row in csv.DictReader(stream)}

    producer = KafkaProducer(
        bootstrap_servers=[args.bootstrap],
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: value.encode("utf-8"),
        acks=1,
        linger_ms=10,
        batch_size=65536,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    injected = []
    started = time.perf_counter()
    try:
        for index, row in enumerate(rows, start=1):
            original = originals.get(row["original_id_transaction"])
            if original is None:
                raise RuntimeError(f"missing clean source row {row['original_id_transaction']}")
            payload_row = dict(original)
            payload_row["id_transaction"] = row["id_transaction"]
            payload = row_to_clean_payload(payload_row)
            if '"is_fraud"' in payload:
                raise RuntimeError("label leaked into Kafka payload")
            meta = producer.send(args.topic, key=row["id_client"], value=payload).get(timeout=15)
            row["kafka_partition"] = str(meta.partition)
            row["kafka_offset"] = str(meta.offset)
            row["kafka_ts_ms"] = str(meta.timestamp)
            injected.append(row)
            target = index / args.rate if args.rate > 0 else 0.0
            delay = target - (time.perf_counter() - started)
            if delay > 0:
                time.sleep(delay)
    finally:
        producer.flush()
        producer.close()

    fields = ["id_transaction", "original_id_transaction", "id_client", "id_commercant", "categorie", "montant",
              "canal", "ville", "pays", "type_carte", "is_fraud", "kafka_partition", "kafka_offset", "kafka_ts_ms"]
    with args.output.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(injected)
    duration = time.perf_counter() - started
    first = min(int(row["kafka_ts_ms"]) for row in injected)
    last = max(int(row["kafka_ts_ms"]) for row in injected)
    print(f"injected={len(injected)} duration={duration:.2f}s configured_rate={args.rate:g} msg/s")
    print(f"t0_ms first={first} last={last} output={args.output}")


if __name__ == "__main__":
    main()
