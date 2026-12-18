# HBase `profils` Schema (authoritative for Step 5a)

Row key: `<id_client>` (`C000001`..`C005000`). Table pre-split on the client prefix at `C001000`, `C002000`, `C003000`, `C004000` (5 regions). Column families `ref` (static) and `stats` (dynamic), `VERSIONS => 1`.

This layout supersedes the `stats` qualifiers listed in `docs/schema.md` §5 and `docs/features.md` §1: amounts are fixed-width integer **cents** instead of `DOUBLE`, so no floating-point drift accumulates in the state. `alert_count`, `avg_montant`, `max_montant`, `last_pays` are not used by any v2 input and are not stored.

All integers are big-endian signed (`>q` = 8 bytes, `>i` = 4 bytes). Codec: `streaming/profile_codec.py`.

| Cell | Encoding | Meaning |
|---|---|---|
| `ref:ville` | UTF-8 | Home city (`clients.csv`) |
| `ref:segment` | UTF-8 | `standard`, `premium`, `jeune`, `senior` |
| `ref:date_inscription` | ASCII `YYYY-MM-DD` (10 bytes) | Tenure basis |
| `ref:age` | `>i` | `age_client` |
| `stats:tx_count` | `>q` | Prior transactions (`prior_tx_count`) |
| `stats:total_cents` | `>q` | Sum of prior amounts in cents (`prior_avg_amount` numerator) |
| `stats:last_ts` | `>q` | Epoch seconds of the last processed transaction; `0` if none |
| `stats:last_ville` | UTF-8 (<= 16 bytes) | City of the last processed transaction; empty if none |
| `stats:last5_cents` | `5 x >q` (40 bytes) | Last 5 prior amounts in cents, oldest first, left-padded with `0`; valid entries = `min(tx_count, 5)` |
| `stats:recent24h` | `N x (>q ts, 16s city)` (24 bytes each, `N <= 64`) | Prior events of the last 24 h, oldest first; city NUL-padded |

A client with `ref` cells only (no `stats` cells) is a cold-start client.

## Rules

- Read the row **before** scoring, write `stats` **after** scoring (`ref` is never rewritten by the stream).
- Within a micro-batch the engine advances the state sequentially per client, ordered by `(ts, id_transaction)`; only the final state is written back.
- `recent24h` is pruned on every update to events with `new_ts - ts <= 86400`. If more than 64 events fall in 24 h the oldest are dropped (silent undercount of `tx_count_prev_*`); the observed maximum in the data is 25 prior events.
- Window semantics follow `hive/features_client.hql`: `tx_count_prev_1h` / `_24h` / `distinct_cities_prev_24h` count prior events with `0 < ts - ts_prev <= 3600 / 86400` (same-second events are excluded); `prior_tx_count`, `*_prev_5`, `time_since_prev_tx_sec`, `is_city_changed_vs_prev` use the previous rows regardless of age, including same-second rows.
- Rounding follows Hive: `log_montant` 6 decimals; `prior_avg_amount`, `avg_amount_prev_5`, `max_amount_prev_5`, `amount_to_prev5_ratio` 4 decimals, half-up.
- Events must arrive per client in non-decreasing `ts` (Kafka key = `id_client`); an earlier event raises an error instead of being scored with wrong state.
- Not stored / not modelled: `burst_flag` (diagnostic only, never a model input; the batch version counts same-minute future rows, so it is not strictly causal and is not computed here).
