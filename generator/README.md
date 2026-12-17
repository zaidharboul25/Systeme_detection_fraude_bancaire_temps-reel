# `generator/` — Real-Time Kafka Transaction Replayer

Replays `data/raw/transactions_50000.csv` or `data/raw/transactions_sale.jsonl` into the Kafka topic `transactions` (3 partitions, key = `id_client`), stripping `is_fraud` and saving ground-truth labels to a side file for evaluation.

## Commands

```bash
# Replay clean transactions at 50 msg/s (first 1000 rows)
python generator/replay.py --source clean --rate 50 --limit 1000

# Replay noisy JSONL stream to test validation & deduplication
python generator/replay.py --source sale --rate 100 --limit 2000

# Inject a burst of known fraud transactions during live demo
python generator/replay.py --source clean --rate 20 --limit 500 --fraud-burst 15
```
