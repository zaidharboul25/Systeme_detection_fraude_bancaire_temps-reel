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
