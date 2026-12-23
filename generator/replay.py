#!/usr/bin/env python3
"""
Real-time Kafka transaction replayer (Step 2 + Step 3 pre-check fixes).
- Supports --source clean | sale | both (low-RAM streaming).
- Unbiased --limit sampling: when 0 < --limit < total_rows, selects a seeded uniform
  sample of line indices across the full file(s) (preserving chronological/file order)
  instead of taking a biased head slice. When --limit 0, streams 100% of rows.
- Collision-free --fraud-burst: mints deterministic synthetic IDs
  `burst-<seed>-<idx:04d>-<orig_suffix>` that can NEVER collide with original UUIDs in
  clean or sale, and logs both `id_transaction` and `original_id_transaction` + Kafka t0
  to data/eval/injected_fraud_ids.csv.
- Strips `is_fraud` from every Kafka payload; preserves malformed/invalid `sale` lines raw.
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

CLIENT_ID_REGEX = re.compile(r'"id_client"\s*:\s*"([^"]+)"')
TX_ID_REGEX = re.compile(r'"id_transaction"\s*:\s*"([^"]+)"')
TS_REGEX = re.compile(r'"ts"\s*:\s*"([^"]*)"')
DAY_REGEX = re.compile(r"^\d{4}-\d{2}-\d{2}")


def count_data_rows_csv(path: Path) -> int:
    with path.open("r", encoding="utf-8") as fh:
        # Subtract 1 for header line
        return max(0, sum(1 for _ in fh) - 1)


def count_lines_jsonl(path: Path) -> int:
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        return sum(1 for _ in fh)


def payload_day(ts: Any) -> str | None:
    """YYYY-MM-DD of a payload ts ('T' or space separated), None when it does not look like a date."""
    text = str(ts or "").strip()
    return text[:10] if DAY_REGEX.match(text) else None


def day_in_range(day: str | None, from_date: str | None, to_date: str | None) -> bool:
    if from_date is None and to_date is None:
        return True
    if day is None:
        return False
    return (from_date is None or day >= from_date) and (to_date is None or day <= to_date)


def build_uniform_index_set(
    total_rows: int, limit: int, seed: int, eligible: set[int] | None = None
) -> set[int] | None:
    """
    Returns None if all rows should be streamed (limit <= 0 or limit >= population size and no
    date filter), otherwise a set of 0-based row indices. `eligible` (rows passing the date filter)
    is applied BEFORE the limit: the seeded uniform sample is drawn from the eligible rows only.
    """
    population = sorted(eligible) if eligible is not None else range(total_rows)
    if limit <= 0 or limit >= len(population):
        return set(eligible) if eligible is not None else None
    rng = random.Random(seed)
    return set(rng.sample(list(population), k=limit))


def eligible_clean_indices(path: Path, from_date: str | None, to_date: str | None) -> set[int] | None:
    if from_date is None and to_date is None:
        return None
    with path.open("r", encoding="utf-8") as fh:
        return {
            idx
            for idx, row in enumerate(csv.DictReader(fh))
            if day_in_range(payload_day(row["ts"]), from_date, to_date)
        }


def eligible_sale_indices(path: Path, from_date: str | None, to_date: str | None) -> set[int] | None:
    """Sale lines whose payload ts cannot be read (corrupt JSON, missing/invalid ts) are excluded when filtering."""
    if from_date is None and to_date is None:
        return None
    eligible: set[int] = set()
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for idx, line in enumerate(fh):
            match = TS_REGEX.search(line)
            if match and day_in_range(payload_day(match.group(1)), from_date, to_date):
                eligible.add(idx)
    return eligible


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
    clean_csv_path: Path,
    count: int,
    seed: int,
    from_date: str | None = None,
    to_date: str | None = None,
) -> list[dict[str, Any]]:
    """
    Selects `count` deterministic fraud rows and assigns collision-free IDs:
    `burst-<seed>-<idx:04d>-<last12chars>` so they never collide with clean/sale UUIDs.
    """
    if count <= 0:
        return []
    fraud_candidates: list[dict[str, Any]] = []
    with clean_csv_path.open("r", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            if str(row.get("is_fraud", "")).strip() == "1" and day_in_range(
                payload_day(row["ts"]), from_date, to_date
            ):
                fraud_candidates.append(row)

    rng = random.Random(seed)
    chosen = rng.sample(fraud_candidates, k=min(count, len(fraud_candidates)))
    minted: list[dict[str, Any]] = []
    for idx, row in enumerate(chosen, start=1):
        orig_id = str(row["id_transaction"]).strip()
        suffix = orig_id.replace("-", "")[-12:]
        new_row = dict(row)
        new_row["original_id_transaction"] = orig_id
        new_row["id_transaction"] = f"burst-{seed}-{idx:04d}-{suffix}"
        minted.append(new_row)
    return minted


NOISE_DEFECTS = ("duplicate", "truncated_json", "missing_field", "negative_amount", "invalid_ts")


def apply_defect(defect: str, payload: str) -> str:
    """Return the defective copy of a clean JSON payload (never touches is_fraud: the payload has none)."""
    if defect == "truncated_json":
        return payload[: len(payload) // 2]
    obj = json.loads(payload)
    if defect == "missing_field":
        obj.pop("ville")
    elif defect == "negative_amount":
        obj["montant"] = -abs(obj["montant"])
    elif defect == "invalid_ts":
        obj["ts"] = "2026-13-45T99:99:99"
    return json.dumps(obj)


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
    for k in ("merch_lat", "merch_long"):  # shop position for the XGBoost scorer (extra columns, Kaggle data)
        if row.get(k) not in (None, ""):
            payload[k] = float(row[k])
    assert "is_fraud" not in payload
    return json.dumps(payload, ensure_ascii=False)


def iter_clean_records(
    clean_csv_path: Path, selected_indices: set[int] | None
) -> Iterator[tuple[str, str, str, int, str]]:
    with clean_csv_path.open("r", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for idx, row in enumerate(reader):
            if selected_indices is not None and idx not in selected_indices:
                continue
            tx_id = str(row["id_transaction"]).strip()
            client_id = str(row["id_client"]).strip()
            label = int(str(row["is_fraud"]).strip())
            raw_json = row_to_clean_payload(row)
            yield (client_id, raw_json, tx_id, label, "clean")


def iter_sale_records(
    sale_jsonl_path: Path,
    sale_labels: dict[str, int],
    selected_indices: set[int] | None,
) -> Iterator[tuple[str, str, str, int, str]]:
    with sale_jsonl_path.open("r", encoding="utf-8", errors="replace") as fh:
        for idx, line in enumerate(fh):
            if selected_indices is not None and idx not in selected_indices:
                continue
            line_no = idx + 1
            raw_str = line.rstrip("\r\n")
            try:
                obj = json.loads(raw_str)
                if isinstance(obj, dict):
                    if "is_fraud" in obj:
                        obj.pop("is_fraud", None)
                        raw_str = json.dumps(obj, ensure_ascii=False)
                    client_id = (
                        str(obj.get("id_client") or "UNKNOWN_CLIENT").strip()
                        or "UNKNOWN_CLIENT"
                    )
                    tx_id = str(
                        obj.get("id_transaction") or f"sale_missing_id_line_{line_no}"
                    ).strip()
                    label = sale_labels.get(tx_id, -1)
                    yield (client_id, raw_str, tx_id, label, "sale")
                    continue
            except json.JSONDecodeError:
                pass

            c_match = CLIENT_ID_REGEX.search(raw_str)
            t_match = TX_ID_REGEX.search(raw_str)
            client_id = c_match.group(1) if c_match else "CORRUPT_CLIENT"
            tx_id = t_match.group(1) if t_match else f"sale_corrupt_line_{line_no}"
            label = sale_labels.get(tx_id, -1)
            yield (client_id, raw_str, tx_id, label, "sale")


def iter_combined_stream(
    source: str,
    limit: int,
    seed: int,
    sale_labels: dict[str, int],
    from_date: str | None = None,
    to_date: str | None = None,
) -> Iterator[tuple[str, str, str, int, str]]:
    if source == "clean":
        total_clean = count_data_rows_csv(CLEAN_CSV_PATH)
        eligible = eligible_clean_indices(CLEAN_CSV_PATH, from_date, to_date)
        clean_idx = build_uniform_index_set(total_clean, limit, seed, eligible)
        yield from iter_clean_records(CLEAN_CSV_PATH, clean_idx)
    elif source == "sale":
        total_sale = count_lines_jsonl(SALE_JSONL_PATH)
        eligible = eligible_sale_indices(SALE_JSONL_PATH, from_date, to_date)
        sale_idx = build_uniform_index_set(total_sale, limit, seed + 1, eligible)
        yield from iter_sale_records(SALE_JSONL_PATH, sale_labels, sale_idx)
    elif source == "both":
        total_clean = count_data_rows_csv(CLEAN_CSV_PATH)
        total_sale = count_lines_jsonl(SALE_JSONL_PATH)
        total_all = total_clean + total_sale
        clean_ok = eligible_clean_indices(CLEAN_CSV_PATH, from_date, to_date)
        sale_ok = eligible_sale_indices(SALE_JSONL_PATH, from_date, to_date)
        pool = sorted(
            (clean_ok if clean_ok is not None else set(range(total_clean)))
            | {total_clean + i for i in (sale_ok if sale_ok is not None else range(total_sale))}
        )
        if limit <= 0 or limit >= len(pool):
            clean_idx = {i for i in pool if i < total_clean} if clean_ok is not None else None
            sale_idx = {i - total_clean for i in pool if i >= total_clean} if sale_ok is not None else None
        else:
            # Uniformly sample `limit` positions across the combined 60k population
            # (preserving the natural 50k:10k ratio OR 50/50? Proportional uniform sample
            # across the combined pool, or proportional split so every row in clean+sale
            # has equal selection probability limit / total_all).
            rng = random.Random(seed)
            combined_sample = rng.sample(pool, k=limit)
            clean_idx = {i for i in combined_sample if i < total_clean}
            sale_idx = {i - total_clean for i in combined_sample if i >= total_clean}

        clean_it = iter_clean_records(CLEAN_CSV_PATH, clean_idx)
        sale_it = iter_sale_records(SALE_JSONL_PATH, sale_labels, sale_idx)
        clean_open = True
        sale_open = True
        while clean_open or sale_open:
            # Interleave 5 clean : 1 sale so both streams progress evenly from start to end
            for _ in range(5):
                if clean_open:
                    try:
                        yield next(clean_it)
                    except StopIteration:
                        clean_open = False
                        break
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
        default=0,
        help="Uniformly sample N base messages (0 = full dataset, no limit).",
    )
    parser.add_argument(
        "--fraud-burst",
        type=int,
        default=0,
        help="Inject N deterministic collision-free fraud rows -> data/eval/injected_fraud_ids.csv.",
    )
    parser.add_argument(
        "--from-date",
        default=None,
        help="Only replay rows whose payload ts day is >= YYYY-MM-DD (applied before --limit).",
    )
    parser.add_argument(
        "--to-date",
        default=None,
        help="Only replay rows whose payload ts day is <= YYYY-MM-DD (applied before --limit).",
    )
    parser.add_argument(
        "--burst-interleave",
        action="store_true",
        help="Send each --fraud-burst copy right after its original row inside the live stream "
        "(instead of after the stream); needs the original rows to be part of the stream.",
    )
    parser.add_argument(
        "--noise-rate",
        type=float,
        default=0.0,
        help="Percent of clean rows (within --from-date/--to-date) that get exactly one defect: duplicate, "
        "truncated JSON, missing field, negative amount or invalid ts -> data/eval/noise_injected.csv.",
    )
    parser.add_argument("--noise-seed", type=int, default=7, help="Seed of the noise selection.")
    parser.add_argument(
        "--seed",
        type=int,
        default=2026,
        help="Random seed for uniform sampling and reproducible --fraud-burst IDs.",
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

    burst_rows = select_seeded_fraud_burst(
        CLEAN_CSV_PATH, args.fraud_burst, args.seed, args.from_date, args.to_date
    )
    sale_labels = (
        load_sale_labels(SALE_LABELS_PATH) if args.source in ("sale", "both") else {}
    )

    # High-throughput async producer (callbacks collect exact partition/offset/t0_ms)
    producer = KafkaProducer(
        bootstrap_servers=[args.bootstrap],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v.encode("utf-8"),
        acks=1,
        linger_ms=10,
        batch_size=65536,
    )

    labels_out_path = EVAL_DIR / "replay_labels.csv"
    injected_out_path = EVAL_DIR / "injected_fraud_ids.csv"
    labels_mode = "a" if (args.append_eval and labels_out_path.exists()) else "w"

    sent_total = 0
    sent_by_source = {"clean": 0, "sale": 0, "fraud_burst": 0, "noise_dup": 0}
    noise_rng = random.Random(args.noise_seed)
    noise_rows: list[list[Any]] = []
    dup_queue: list[list[Any]] = []  # [due_sent_total, client_key, payload]
    pending_futures: list[tuple[Any, list[Any]]] = []
    start_perf = time.perf_counter()

    def flush_pending(writer: Any, force_all: bool = False) -> None:
        if not force_all and len(pending_futures) < 2000:
            return
        for fut, prefix_cols in pending_futures:
            meta = fut.get(timeout=30)
            writer.writerow([*prefix_cols, meta.partition, meta.offset, meta.timestamp])
        pending_futures.clear()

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

        burst_by_original = {str(r["original_id_transaction"]).strip(): r for r in burst_rows}
        injected_rows: list[list[Any]] = []

        def send_burst_row(row: dict[str, Any]) -> None:
            nonlocal sent_total
            tx_id = str(row["id_transaction"]).strip()
            client_key = str(row["id_client"]).strip()
            meta = producer.send(
                args.topic, key=client_key, value=row_to_clean_payload(row)
            ).get(timeout=15)
            sent_total += 1
            sent_by_source["fraud_burst"] += 1
            label_writer.writerow([tx_id, 1, "fraud_burst", meta.partition, meta.offset, meta.timestamp])
            injected_rows.append(
                [
                    tx_id,
                    str(row["original_id_transaction"]).strip(),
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

        def send_due_duplicates(force: bool = False) -> None:
            nonlocal sent_total
            for item in [d for d in dup_queue if force or sent_total >= d[0]]:
                dup_queue.remove(item)
                producer.send(args.topic, key=item[1], value=item[2])
                sent_total += 1
                sent_by_source["noise_dup"] += 1
                throttle(sent_total)

        for client_key, raw_payload, tx_id, is_fraud, src_tag in iter_combined_stream(
            args.source, args.limit, args.seed, sale_labels, args.from_date, args.to_date
        ):
            if args.noise_rate > 0 and src_tag == "clean" and noise_rng.random() * 100 < args.noise_rate:
                defect = noise_rng.choice(NOISE_DEFECTS)
                noise_rows.append([tx_id, defect, client_key, sent_total])
                if defect == "duplicate":
                    dup_queue.append([sent_total + 1 + noise_rng.randint(2, 8), client_key, raw_payload])
                else:
                    raw_payload = apply_defect(defect, raw_payload)
            fut = producer.send(args.topic, key=client_key, value=raw_payload)
            pending_futures.append((fut, [tx_id, is_fraud, src_tag]))
            sent_total += 1
            sent_by_source[src_tag] += 1

            flush_pending(label_writer, force_all=False)
            throttle(sent_total)
            if args.burst_interleave and tx_id in burst_by_original:
                send_burst_row(burst_by_original.pop(tx_id))
            send_due_duplicates()

            if sent_total % 10000 == 0:
                elapsed = max(1e-6, time.perf_counter() - start_perf)
                print(
                    f"[replay] sent={sent_total:,} (clean={sent_by_source['clean']:,}, "
                    f"sale={sent_by_source['sale']:,}) eff_rate={sent_total / elapsed:.1f} msg/s"
                )

        send_due_duplicates(force=True)
        flush_pending(label_writer, force_all=True)
        if args.noise_rate > 0:
            with (EVAL_DIR / "noise_injected.csv").open("w", newline="", encoding="utf-8") as nfh:
                noise_writer = csv.writer(nfh)
                noise_writer.writerow(["id_transaction", "defect", "id_client", "stream_index"])
                noise_writer.writerows(noise_rows)
            print(f"[replay] Noise injected: {len(noise_rows)} rows -> {EVAL_DIR / 'noise_injected.csv'}")

        if args.burst_interleave and burst_by_original:
            print(f"[replay] WARNING: {len(burst_by_original)} burst originals were not in the stream; sending them last")
        remaining = list(burst_by_original.values()) if args.burst_interleave else burst_rows
        if remaining:
            print(
                f"[replay] Injecting --fraud-burst={len(remaining)} collision-free seeded "
                f"fraud rows (seed={args.seed}) -> {injected_out_path}"
            )
            for row in remaining:
                send_burst_row(row)
        if burst_rows:
            with injected_out_path.open("w", newline="", encoding="utf-8") as bfh:
                burst_writer = csv.writer(bfh)
                burst_writer.writerow(
                    [
                        "id_transaction",
                        "original_id_transaction",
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
                burst_writer.writerows(injected_rows)

    producer.flush()
    producer.close()

    total_elapsed = max(1e-6, time.perf_counter() - start_perf)
    print(
        f"[replay] DONE: total_sent={sent_total:,} "
        f"(clean={sent_by_source['clean']:,}, sale={sent_by_source['sale']:,}, "
        f"fraud_burst={sent_by_source['fraud_burst']:,}, noise_dup={sent_by_source['noise_dup']:,}) in {total_elapsed:.2f}s "
        f"({sent_total / total_elapsed:.1f} msg/s)"
    )
    print(f"[replay] Ground-truth side file : {labels_out_path}")
    if burst_rows:
        print(f"[replay] Injected fraud IDs     : {injected_out_path}")


if __name__ == "__main__":
    main()
