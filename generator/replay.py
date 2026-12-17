#!/usr/bin/env python3
"""
Real-time Kafka transaction replayer for Step 2+.
- Supports --source clean | sale | both (streamed line-by-line, low RAM).
- Strips `is_fraud` from every Kafka message payload; uses `id_client` as Kafka key.
- Preserves malformed/duplicate/invalid lines in `sale` mode as-is so Bronze captures
  raw bytes and Silver/Streaming quarantine tests real data corruption.
- Supports --fraud-burst N (seeded) to inject a fixed, reproducible list of fraud IDs
  saved to data/eval/injected_fraud_ids.csv with Kafka record timestamp t0 (ms).
- Saves all emitted ground-truth labels + Kafka (partition, offset, t0_ms) to
  data/eval/replay_labels.csv.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import re
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from kafka import KafkaProducer

ROOT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT_DIR / "data" / "raw"
EVAL_DIR = ROOT_DIR / "data" / "eval"

CLEAN_CSV_PATH = RAW_DIR / "transactions_50000.csv"
SALE_JSONL_PATH = RAW_DIR / "transactions_sale.jsonl"
SALE_LABELS_PATH = RAW_DIR / "labels_sale.csv"

STREAM_FIELDS = [
    "id_transaction",
    "ts",
    "id_client",
    "id_commercant",
    "categorie",
    "montant",
    "canal",
    "ville",
    "pays",
    "type_carte",
]

CLIENT_ID_REGEX = re.compile(r'"id_client"\s*:\s*"([^"]+)"')
TX_ID_REGEX = re.compile(r'"id_transaction"\s*:\s*"([^"]+)"')


def load_sale_labels(labels_path: Path) -> dict[str, int]:
    labels: dict[str, int] = {}
    if not labels_path.exists():
        return labels
    with labels_path.open("r", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            tid = (row.get("id_transaction") or "").strip()
            val = (row.get("is_fraud") or "").strip()
            if tid and val in ("0", "1"):
                labels[tid] = int(val)
    return labels


def select_seeded_fraud_burst(
    clean_csv_path: Path, count: int, seed: int
) -> list[dict[str, Any]]:
    if count <= 0:
        return []
    fraud_candidates: list[dict[str, Any]] = []
    with clean_csv_path.open("r", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            if str(row.get("is_fraud", "")).strip() == "1":
                fraud_candidates.append(row)

    rng = random.Random(seed)
    chosen = rng.sample(fraud_candidates, k=min(count, len(fraud_candidates)))
    return chosen


def row_to_clean_payload(row: dict[str, Any]) -> str:
    payload = {
        "id_transaction": str(row["id_transaction"]).strip(),
        "ts": str(row["ts"]).strip(),
        "id_client": str(row["id_client"]).strip(),
        "id_commercant": str(row["id_commercant"]).strip(),
        "categorie": str(row["categorie"]).strip(),
        "montant": float(row["montant"]),
        "canal": str(row["canal"]).strip(),
        "ville": str(row["ville"]).strip(),
        "pays": str(row["pays"]).strip(),
        "type_carte": str(row["type_carte"]).strip(),
    }
    assert "is_fraud" not in payload
    return json.dumps(payload, ensure_ascii=False)


def iter_clean_records(
    clean_csv_path: Path, excluded_ids: set[str]
) -> Iterator[tuple[str, str, str, int, str]]:
    """Yields (kafka_key, raw_json_str, id_transaction, is_fraud, source_tag)."""
    with clean_csv_path.open("r", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            tx_id = str(row["id_transaction"]).strip()
            if tx_id in excluded_ids:
                continue
            client_id = str(row["id_client"]).strip()
            label = int(str(row["is_fraud"]).strip())
            raw_json = row_to_clean_payload(row)
            yield (client_id, raw_json, tx_id, label, "clean")


def iter_sale_records(
    sale_jsonl_path: Path, sale_labels: dict[str, int]
) -> Iterator[tuple[str, str, str, int, str]]:
    """
    Streams transactions_sale.jsonl line-by-line without altering corrupt/invalid lines.
    Strips `is_fraud` defensively if it ever appears in a parseable JSON object.
    """
    with sale_jsonl_path.open("r", encoding="utf-8", errors="replace") as fh:
        for line_no, line in enumerate(fh, start=1):
            raw_str = line.rstrip("\r\n")
            try:
                obj = json.loads(raw_str)
                if isinstance(obj, dict):
                    if "is_fraud" in obj:
                        obj.pop("is_fraud", None)
                        raw_str = json.dumps(obj, ensure_ascii=False)
                    client_id = str(obj.get("id_client") or "UNKNOWN_CLIENT").strip() or "UNKNOWN_CLIENT"
                    tx_id = str(obj.get("id_transaction") or f"sale_missing_id_line_{line_no}").strip()
                    label = sale_labels.get(tx_id, -1)
                    yield (client_id, raw_str, tx_id, label, "sale")
                    continue
            except json.JSONDecodeError:
                pass

            # Malformed / truncated JSON line: extract best-effort client/tx id via regex, keep raw bytes intact
            c_match = CLIENT_ID_REGEX.search(raw_str)
            t_match = TX_ID_REGEX.search(raw_str)
            client_id = c_match.group(1) if c_match else "CORRUPT_CLIENT"
            tx_id = t_match.group(1) if t_match else f"sale_corrupt_line_{line_no}"
            label = sale_labels.get(tx_id, -1)
            yield (client_id, raw_str, tx_id, label, "sale")


def iter_combined_stream(
    source: str, excluded_clean_ids: set[str], sale_labels: dict[str, int]
) -> Iterator[tuple[str, str, str, int, str]]:
    if source == "clean":
        yield from iter_clean_records(CLEAN_CSV_PATH, excluded_clean_ids)
    elif source == "sale":
        yield from iter_sale_records(SALE_JSONL_PATH, sale_labels)
    elif source == "both":
        clean_it = iter_clean_records(CLEAN_CSV_PATH, excluded_clean_ids)
        sale_it = iter_sale_records(SALE_JSONL_PATH, sale_labels)
        clean_open = True
        sale_open = True
        while clean_open or sale_open:
            if clean_open:
                try:
                    yield next(clean_it)
                except StopIteration:
                    clean_open = False
            if sale_open:
                try:
                    yield next(sale_it)
                except StopIteration:
                    sale_open = False
    else:
        raise ValueError(f"Unsupported source: {source}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Replay bank transactions into Kafka topic `transactions` (is_fraud stripped)."
    )
    parser.add_argument(
        "--bootstrap",
        default="localhost:9092",
        help="Kafka bootstrap server (host: localhost:9092, container: kafka:29092).",
    )
    parser.add_argument("--topic", default="transactions", help="Target Kafka topic.")
    parser.add_argument(
        "--source",
        choices=["clean", "sale", "both"],
        default="clean",
        help="Input stream source: clean CSV, noisy sale JSONL, or interleaved both.",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=50.0,
        help="Target send rate in messages/second (0 = unthrottled).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=1000,
        help="Max base messages to send from --source (0 = entire file(s)).",
    )
    parser.add_argument(
        "--fraud-burst",
        type=int,
        default=0,
        help="Inject N deterministic seeded fraud rows and save them to data/eval/injected_fraud_ids.csv.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=2026,
        help="Random seed for reproducible --fraud-burst selection.",
    )
    parser.add_argument(
        "--append-eval",
        action="store_true",
        help="Append to data/eval/replay_labels.csv instead of overwriting.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    EVAL_DIR.mkdir(parents=True, exist_ok=True)

    burst_rows = select_seeded_fraud_burst(CLEAN_CSV_PATH, args.fraud_burst, args.seed)
    burst_ids = {str(r["id_transaction"]).strip() for r in burst_rows}

    sale_labels = load_sale_labels(SALE_LABELS_PATH) if args.source in ("sale", "both") else {}

    producer = KafkaProducer(
        bootstrap_servers=[args.bootstrap],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        acks="all",
        linger_ms=5,
    )

    labels_out_path = EVAL_DIR / "replay_labels.csv"
    injected_out_path = EVAL_DIR / "injected_fraud_ids.csv"
    labels_mode = "a" if (args.append_eval and labels_out_path.exists()) else "w"

    sent_total = 0
    sent_base = 0
    sent_by_source = {"clean": 0, "sale": 0, "fraud_burst": 0}
    start_perf = time.perf_counter()

    def throttle(msg_index: int) -> None:
        if args.rate > 0:
            target_elapsed = msg_index / args.rate
            actual_elapsed = time.perf_counter() - start_perf
            if target_elapsed > actual_elapsed:
                time.sleep(target_elapsed - actual_elapsed)

    with labels_out_path.open(labels_mode, newline="", encoding="utf-8") as lfh:
        label_writer = csv.writer(lfh)
        if labels_mode == "w":
            label_writer.writerow(
                [
                    "id_transaction",
                    "is_fraud",
                    "source",
                    "kafka_partition",
                    "kafka_offset",
                    "kafka_ts_ms",
                ]
            )

        stream_iter = iter_combined_stream(args.source, burst_ids, sale_labels)
        for client_key, raw_payload, tx_id, is_fraud, src_tag in stream_iter:
            if args.limit > 0 and sent_base >= args.limit:
                break

            meta = producer.send(args.topic, key=client_key, value=raw_payload).get(timeout=15)
            sent_base += 1
            sent_total += 1
            sent_by_source[src_tag] += 1

            label_writer.writerow(
                [tx_id, is_fraud, src_tag, meta.partition, meta.offset, meta.timestamp]
            )
            throttle(sent_total)

            if sent_total % 500 == 0:
                elapsed = max(1e-6, time.perf_counter() - start_perf)
                print(
                    f"[replay] sent={sent_total:,} (clean={sent_by_source['clean']:,}, "
                    f"sale={sent_by_source['sale']:,}) eff_rate={sent_total / elapsed:.1f} msg/s"
                )

        # Inject deterministic fraud burst and record t0 = meta.timestamp (Kafka CREATE_TIME ms)
        if burst_rows:
            print(
                f"[replay] Injecting --fraud-burst={len(burst_rows)} seeded fraud rows "
                f"(seed={args.seed}) -> {injected_out_path}"
            )
            with injected_out_path.open("w", newline="", encoding="utf-8") as bfh:
                burst_writer = csv.writer(bfh)
                burst_writer.writerow(
                    [
                        "id_transaction",
                        "id_client",
                        "id_commercant",
                        "categorie",
                        "montant",
                        "canal",
                        "ville",
                        "pays",
                        "type_carte",
                        "is_fraud",
                        "kafka_partition",
                        "kafka_offset",
                        "kafka_ts_ms",
                    ]
                )
                for row in burst_rows:
                    tx_id = str(row["id_transaction"]).strip()
                    client_key = str(row["id_client"]).strip()
                    raw_payload = row_to_clean_payload(row)
                    meta = producer.send(args.topic, key=client_key, value=raw_payload).get(
                        timeout=15
                    )
                    sent_total += 1
                    sent_by_source["fraud_burst"] += 1

                    label_writer.writerow(
                        [tx_id, 1, "fraud_burst", meta.partition, meta.offset, meta.timestamp]
                    )
                    burst_writer.writerow(
                        [
                            tx_id,
                            client_key,
                            str(row["id_commercant"]).strip(),
                            str(row["categorie"]).strip(),
                            float(row["montant"]),
                            str(row["canal"]).strip(),
                            str(row["ville"]).strip(),
                            str(row["pays"]).strip(),
                            str(row["type_carte"]).strip(),
                            1,
                            meta.partition,
                            meta.offset,
                            meta.timestamp,
                        ]
                    )
                    throttle(sent_total)

    producer.flush()
    producer.close()

    total_elapsed = max(1e-6, time.perf_counter() - start_perf)
    print(
        f"[replay] DONE: total_sent={sent_total:,} "
        f"(clean={sent_by_source['clean']:,}, sale={sent_by_source['sale']:,}, "
        f"fraud_burst={sent_by_source['fraud_burst']:,}) in {total_elapsed:.2f}s "
        f"({sent_total / total_elapsed:.1f} msg/s)"
    )
    print(f"[replay] Ground-truth side file : {labels_out_path}")
    if burst_rows:
        print(f"[replay] Injected fraud IDs     : {injected_out_path}")


if __name__ == "__main__":
    main()
