# HBase `profils` Schema (authoritative for Step 5a)

Row key: `<id_client>` (`C000001`..`C005000`). Table pre-split on the client prefix at `C001000`, `C002000`, `C003000`, `C004000` (5 regions). Column families `ref` (static) and `stats` (dynamic), `VERSIONS => 1`.

This layout supersedes the `stats` qualifiers listed in `docs/schema.md` §5 and `docs/features.md` §1: amounts used by the `*_prev_5` features are fixed-width integer **cents**, and the sum behind `prior_avg_amount` is a deliberate IEEE double (see below). `alert_count`, `avg_montant`, `max_montant`, `last_pays` are not used by any v2 input and are not stored.

All integers are big-endian signed (`>q` = 8 bytes, `>i` = 4 bytes). Codec: `streaming/profile_codec.py`.

| Cell | Encoding | Meaning |
|---|---|---|
| `ref:ville` | UTF-8 | Home city (`clients.csv`) |
| `ref:segment` | UTF-8 | `standard`, `premium`, `jeune`, `senior` |
| `ref:date_inscription` | ASCII `YYYY-MM-DD` (10 bytes) | Tenure basis |
| `ref:age` | `>i` | `age_client` |
| `stats:tx_count` | `>q` | Prior transactions (`prior_tx_count`) |
| `stats:total_montant` | `>d` (IEEE double) | Running sum of prior `montant`, added sequentially in `(ts, id_transaction)` order (`prior_avg_amount` numerator) |
| `stats:last_ts` | `>q` | Epoch seconds of the last processed transaction; `0` if none |
| `stats:last_ville` | UTF-8 (<= 16 bytes) | City of the last processed transaction; empty if none |
| `stats:last5_cents` | `5 x >q` (40 bytes) | Last 5 prior amounts in cents, oldest first, left-padded with `0`; valid entries = `min(tx_count, 5)` |
| `stats:recent_ids` | `N x >q` (`N <= 64`) | Signed 64-bit BLAKE2b hashes of the last 64 processed `id_transaction`, oldest first; idempotency check of the scorer |
| `stats:recent24h` | `N x (>q ts, 16s city)` (24 bytes each, `N <= 64`) | Prior events of the last 24 h, oldest first; city NUL-padded |

Special row `_batch_marker` (cells `stats:last_batch_id` `>q`, `stats:last_query_id` UTF-8): written with every batch's profile updates by `fraud_scorer.py`; a batch of the same streaming query whose id is already stored is skipped when Spark replays it after a crash.

A client with `ref` cells only (no `stats` cells) is a cold-start client.

## Rules

- Read the row **before** scoring, write `stats` **after** scoring (`ref` is never rewritten by the stream).
- Within a micro-batch the engine advances the state sequentially per client, ordered by `(ts, id_transaction)`; only the final state is written back.
- `recent24h` is pruned on every update to events with `new_ts - ts <= 86400`. If more than 64 events fall in 24 h the oldest are dropped (silent undercount of `tx_count_prev_*`); the observed maximum in the data is 25 prior events.
- Window semantics follow `hive/features_client.hql`: `tx_count_prev_1h` / `_24h` / `distinct_cities_prev_24h` count prior events with `0 < ts - ts_prev <= 3600 / 86400` (same-second events are excluded); `prior_tx_count`, `*_prev_5`, `time_since_prev_tx_sec`, `is_city_changed_vs_prev` use the previous rows regardless of age, including same-second rows.
- `prior_avg_amount` uses a double running sum on purpose: Hive's `AVG()` accumulates doubles, and 555 of the 7,552 test rows are exact half-way ties at 4 decimals (e.g. mean `301.94125`). The double sum drifts to `301.94124999999997` on 102 of them, so Hive rounds down; an exact cent sum would round up and disagree with the table the model was trained on.
- Rounding follows Hive: `log_montant` 6 decimals; `prior_avg_amount`, `avg_amount_prev_5`, `max_amount_prev_5`, `amount_to_prev5_ratio` 4 decimals, half-up.
- Events must arrive per client in non-decreasing `ts` (Kafka key = `id_client`); an earlier event raises an error instead of being scored with wrong state.
- Not stored / not modelled: `burst_flag` (diagnostic only, never a model input; the batch version counts same-minute future rows, so it is not strictly causal and is not computed here).
