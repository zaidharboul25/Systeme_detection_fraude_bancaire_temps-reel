# `generator/` — Real-Time Kafka Transaction Replayer (`replay.py`)

Streams `data/raw/transactions_50000.csv` (`clean`), `data/raw/transactions_sale.jsonl` (`sale`), or an interleaved 1:1 mix (`both`) into the Kafka topic `transactions` (`localhost:9092`, key = `id_client`).

- **`is_fraud` is NEVER emitted to Kafka.** Ground-truth labels + Kafka `(partition, offset, kafka_ts_ms)` are written locally to `data/eval/replay_labels.csv`.
- In `sale` / `both` modes, truncated JSON, missing fields, negative amounts, and duplicates are forwarded **as raw bytes** so Bronze preserves them and Silver/Streaming quarantine rejects and counts them.
- `--fraud-burst K --seed 2026` injects a deterministic seeded set of `K` known fraud transactions and writes them (including `t0 = kafka_ts_ms`) to `data/eval/injected_fraud_ids.csv`.

## Commands

```bash
# Replay 1,000 clean transactions at 100 msg/s
python generator/replay.py --source clean --rate 100 --limit 1000

# Replay 1,000 noisy JSONL records (preserves malformed/duplicate lines)
python generator/replay.py --source sale --rate 100 --limit 1000

# Replay interleaved clean + sale stream with 20 deterministic seeded fraud-burst rows
python generator/replay.py --source both --rate 150 --limit 2000 --fraud-burst 20 --seed 2026
```
