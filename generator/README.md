# `generator/` — Real-Time Kafka Transaction Replayer (`replay.py`)

Streams `data/raw/transactions_50000.csv` (`clean`), `data/raw/transactions_sale.jsonl` (`sale`), or an interleaved 1:1 mix (`both`) into the Kafka topic `transactions` (`localhost:9092`, key = `id_client`).

- **`is_fraud` is NEVER emitted to Kafka.** Ground-truth labels + Kafka `(partition, offset, kafka_ts_ms)` are written locally to `data/eval/replay_labels.csv`.
- In `sale` / `both` modes, truncated JSON, missing fields, negative amounts, and duplicates are forwarded **as raw bytes** so Bronze preserves them and Silver/Streaming quarantine rejects and counts them.
- `--fraud-burst K --seed 2026` injects a deterministic seeded set of `K` known fraud transactions and writes them (including `t0 = kafka_ts_ms`) to `data/eval/injected_fraud_ids.csv`.

- `--from-date YYYY-MM-DD` / `--to-date YYYY-MM-DD` keep only rows whose payload `ts` day is in range, applied **before** `--limit` (lines with an unreadable `ts` are excluded while a date filter is active). `--burst-interleave` sends each `--fraud-burst` copy right after its original row inside the live stream (bursts are drawn from the date range).

## Commands

```bash
# Replay 1,000 clean transactions at 100 msg/s
python generator/replay.py --source clean --rate 100 --limit 1000

# Replay 1,000 noisy JSONL records (preserves malformed/duplicate lines)
python generator/replay.py --source sale --rate 100 --limit 1000

# Replay interleaved clean + sale stream with 20 deterministic seeded fraud-burst rows
python generator/replay.py --source both --rate 150 --limit 2000 --fraud-burst 20 --seed 2026
```

```bash
# Test period only (7,552 rows) at 500 msg/s; reset the scoring state first with bash hbase/reset_state.sh
python generator/replay.py --source clean --from-date 2026-06-04 --to-date 2026-06-30 --rate 500
```

## Demo noise mode

`--noise-rate R --noise-seed S` (default seed 7): R% of clean rows in the `--from-date/--to-date` window get exactly one defect — `duplicate` (same payload re-sent 3–9 messages later), `truncated_json`, `missing_field` (ville), `negative_amount`, `invalid_ts`. `is_fraud` is never sent. The list is written to `data/eval/noise_injected.csv` (`id_transaction, defect, id_client, stream_index`). Proof: `streaming/noise_proof.py`.

```bash
python generator/replay.py --source clean --from-date 2026-06-04 --to-date 2026-06-30 --rate 300 --noise-rate 5
```
