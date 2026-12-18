# HBase `alertes` and `alertes_live` (Step 5b)

Both tables have column families `tx` and `score`, `VERSIONS => 1`. Integers are big-endian signed (`>q`, 8 bytes); doubles are `>d`. Amounts are integer cents. Codec: `streaming/alert_codec.py`. Created by `hbase/init_alertes.sh`.

An alert is a scored transaction with `proba >= threshold`, where `threshold` and `high_severity_threshold` are read from `/models/v2/metadata.json` at job start.

## `alertes` (per-client history)

- Row key: `<id_client>#<reversed_ts>#<id_transaction>`, `reversed_ts = 9999999999999 - payload_ts_epoch_ms`, zero-padded to 13 digits. The payload `ts` is read as UTC. A prefix scan on `<id_client>#` returns that client's alerts newest first.
- Pre-split like `profils`: `C001000#`, `C002000#`, `C003000#`, `C004000#` (5 regions).
- Writes are idempotent: the same transaction always maps to the same row key and content (except the timing cells).

## `alertes_live` (global feed for the dashboard)

- Row key: `<reversed_scored_at_ms>#<id_transaction>`, `reversed_scored_at_ms = 9999999999999 - scored_at_ms` (13 digits). A scan from the start of the table returns the latest alerts first.
- Column-family TTL: `86400` s (24 h) on `tx` and `score`; single region.
- Written in the same `foreachBatch` as `alertes` with the same cells.

## Cells (identical in both tables)

| Cell | Encoding | Meaning |
|---|---|---|
| `tx:id_transaction` | UTF-8 | Needed because `alertes_live` keys do not contain the client |
| `tx:id_client` | UTF-8 | Same reason |
| `tx:montant_cents` | `>q` | `round(montant * 100)` |
| `tx:categorie`, `tx:canal`, `tx:ville`, `tx:pays` | UTF-8 | Payload fields |
| `tx:ts` | UTF-8 | Payload `ts` as received |
| `score:proba` | `>d` | `/models/v2` fraud probability |
| `score:severity` | ASCII | `high` if `proba >= high_severity_threshold`, else `alert` |
| `score:threshold` | `>d` | Alert threshold in force |
| `score:kafka_ts_ms` | `>q` | `t0`: Kafka record timestamp |
| `score:scored_at_ms` | `>q` | `t1`: wall clock right after the HBase puts of the batch committed |
| `score:latency_ms` | `>q` | `t1 - t0` |

`tx:id_transaction` and `tx:id_client` are additions to the requested column list.

## Kafka topic `alertes`

Unchanged contract from `docs/schema.md` §3: JSON with the payload fields plus `scored_at`, `fraud_probability`, `threshold`, `is_alert` (always `1`), key `id_client`.

## Hive on HBase (`hive/hbase_alertes.hql`)

`fraud_dw.alertes_hbase` is an external table (`HBaseStorageHandler`) over `alertes`; `fraud_dw.alertes_v` is the view to query. Mapping: `:key` as `rowkey STRING`; numeric cells (`montant_cents`, `proba`, `threshold`, `kafka_ts_ms`, `scored_at_ms`, `latency_ms`) as `BIGINT`/`DOUBLE` with `#b` (big-endian binary, what `alert_codec.py` writes); text cells as `STRING`. Without `#b`, Hive would read the 8 raw bytes as text and return garbage or NULL.

The view splits `rowkey` into `id_client`, `reversed_ts` (BIGINT), `id_transaction`, derives `payload_ts` as `from_unixtime((9999999999999 - reversed_ts) / 1000)` (the session timezone is UTC in `fraud-hive`), `day` from `tx:ts`, and `montant_mad = montant_cents / 100` as `DECIMAL(12,2)`.

**Fixed-width comparison trap.** `reversed_ts` in the row key is a zero-padded 13-digit string, so string order equals numeric order, and a larger value means an *older* transaction. This only holds while the width is fixed (an unpadded or shorter value would sort wrongly as a string); in the view it is cast to `BIGINT` (13 digits do not fit `INT`, which silently overflows to NULL), so compare it as a number, never against a hand-written string such as `'999999'`. Filters on `rowkey`/`id_client` are pushed down to HBase as a range scan only when they are constants on the key prefix (e.g. `rowkey >= 'C000002#' AND rowkey < 'C000002$'`); a predicate on `reversed_ts` or any other cell (`day`, `severity`) is a full table scan.
