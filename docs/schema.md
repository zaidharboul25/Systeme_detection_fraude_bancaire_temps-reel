# Frozen Data Contracts, Schemas & Storage Layout (`Step 0` + `Step 1` Endpoints)

Generated from deterministic profiling of `data/raw/*` via `python docs/profile_data.py`.

---

## 1. Real Profiling Summary (Ground Truth)

| Dataset | Rows | Fraud Count (`is_fraud=1`) | Fraud Rate | Nulls / Empty | Duplicates | Referential Integrity |
|---|---:|---:|---:|---:|---:|---|
| `clients.csv` | 5,000 | N/A | N/A | 0 | 0 | Primary reference (`C000001`..`C005000`) |
| `commercants.csv` | 800 | N/A | N/A | 0 | 0 | Primary reference (`M00001`..`M00800`) |
| `transactions_50000.csv` | 50,000 | 750 | **1.5000%** | 0 | 0 | 100% match (`50,000/50,000` in `clients.csv` & `commercants.csv`) |
| `transactions_sale.jsonl` | 10,000 lines | N/A (no `is_fraud` key) | N/A | 100 missing `ville` | 300 duplicate `id_transaction` | 100% match on all 9,950 parseable JSON rows |
| `labels_sale.csv` | 10,000 | 171 | **1.7100%** | 0 | 0 | `9,650/9,650` unique parsed JSON IDs match (`9,700` distinct raw lines incl. 50 truncated JSONs + `300` exact duplicates = `10,000`) |
| `paysim.csv` | ~6.36M (`470.67 MB`) | N/A (volume only) | N/A | Not loaded in RAM | N/A | Batch HDFS / Pig / MapReduce / Hive volume tests **only** (balance leakage forbidden in ML) |

### Amount (`montant`) Distribution in `transactions_50000.csv`
- **`is_fraud = 0`** (`49,250` rows): `mean = 382.16`, `std = 995.49`, `min = 5.00`, `median = 142.25`, `p95 = 1,430.57`, `max = 30,000.00`
- **`is_fraud = 1`** (`750` rows): `mean = 872.33`, `std = 1,272.02`, `min = 1.07`, `median = 250.46`, `p95 = 3,330.01`, `max = 8,268.23`

### Exact Breakdown of `transactions_sale.jsonl` (10,000 lines)
- **Strictly valid & unique records**: **9,400**
- **Invalid or duplicate records**: **600** (mutually exclusive in this dataset):
  1. `duplicate_id_transaction`: **300** (exact duplicate lines re-emitting previously seen valid transactions)
  2. `missing_required_key` (`ville` omitted): **100**
  3. `negative_montant` (`montant < 0`, e.g., `-239.65`): **100**
  4. `malformed_or_truncated_json` (cut mid-string): **50**
  5. `invalid_timestamp` (`ts = "NOT_A_TIMESTAMP"`): **50**

---

## 2. Mismatches Flagged & Frozen Fixes

1. **Mismatch A — Timestamp separator mismatch between `transactions_50000.csv` and `transactions_sale.jsonl`**:
   - *Observation*: `transactions_50000.csv` formats `ts` as ISO-8601 with `'T'` (`2026-01-01T00:08:55`, all 50,000 rows), whereas `transactions_sale.jsonl` uses a space separator (`2026-01-01 00:08:55`, all 9,900 valid-timestamp rows).
   - *Fix*:
     - `generator/replay.py` emits canonical ISO-8601 `YYYY-MM-DDTHH:MM:SS` when replaying CSV, and forwards raw lines unchanged when replaying `transactions_sale.jsonl` (`--source sale`) so stream validation is genuinely tested.
     - In Spark Structured Streaming & Pig/MapReduce cleaning, normalize `regexp_replace(ts, 'T', ' ')` before `to_timestamp(..., 'yyyy-MM-dd HH:mm:ss')` so **both** `'T'` and `' '` formats parse identically into `TIMESTAMP`. Any row failing `to_timestamp` (such as `"NOT_A_TIMESTAMP"`) is routed to quarantine / dropped from scoring.
2. **Mismatch B — `README_dataset.txt` vs actual `transactions_50000.csv` columns**:
   - *Observation*: `README_dataset.txt` describes an older 8-column English toy schema (`transaction_id, amount, hour, merchant_category, country, transaction_frequency, account_age_days, is_fraud`) matching the archived duplicate `transactions_50000(1).csv`, whereas the actual `data/raw/transactions_50000.csv` (6.1 MB) has the exact 11 French columns matching the target architecture (`id_transaction, ts, id_client, id_commercant, categorie, montant, canal, ville, pays, type_carte, is_fraud`).
   - *Fix*: Ignore the stale column list in `README_dataset.txt`; freeze `data/raw/transactions_50000.csv` (11 columns) as the canonical dataset.
3. **Mismatch C — `tx.ville` / `tx.categorie` vs `commercants.csv` attributes**:
   - *Observation*: In `transactions_50000.csv`, `tx.ville != commercants.ville` on `41,500 / 50,000` rows (and `tx.categorie != commercants.categorie` on `282` rows), while `tx.ville` also differs from `clients.ville` when a client travels or buys online.
   - *Fix*: Keep transaction-level `ville` and `categorie` as the event location/category, and rename joined reference columns to `ville_client`, `segment_client`, `date_inscription`, `age_client`, `ville_commercant`, `categorie_commercant`. Notice that `tx.ville != ville_client` (`is_away_from_home_city`) is a legitimate real-time feature!
4. **Mismatch D — Missing `ville` & negative `montant` in `transactions_sale.jsonl`**:
   - *Observation*: 100 rows omit `ville` completely, and 100 rows have `montant < 0`.
   - *Fix*: Stream validation rule rejects any record where `corrupt_record IS NOT NULL`, any required key (`id_transaction`, `ts`, `id_client`, `id_commercant`, `categorie`, `montant`, `canal`, `ville`, `pays`, `type_carte`) is `NULL` or empty, `event_ts IS NULL`, or `montant <= 0.0`. Validated records are then deduplicated via `withWatermark("event_ts", "10 minutes").dropDuplicatesWithinWatermark(["id_transaction"])`.

---

## 3. Frozen Kafka Listeners, Topics & JSON Schemas

### Kafka Dual Listeners (KRaft Mode, No ZooKeeper)
- **`INTERNAL` listener** (`kafka:29092`): used by all Docker containers on `fraud-net` (`fraud-spark`, `fraud-kafka` CLI, inter-broker).
- **`EXTERNAL` listener** (`localhost:9092`): used by host Python scripts (`generator/replay.py`, `dashboard/app.py`, host verification tools).
- **`CONTROLLER` listener** (`kafka:9093`): internal KRaft quorum voter (`1@kafka:9093`).

### Topic 1: `transactions`
- **Partitions**: `3` | **Replication factor**: `1`
- **Message Key**: `id_client` (UTF-8 string, e.g. `"C003093"`) — guarantees per-client ordering within a partition.
- **Hard Rule**: `is_fraud` is **NEVER** present in the Kafka message payload.

#### Frozen Payload Schema (`transactions`)
```json
{
  "id_transaction": "00000000-0000-0000-1ac8-c067df258e48",
  "ts": "2026-01-01T00:08:55",
  "id_client": "C003093",
  "id_commercant": "M00218",
  "categorie": "sante",
  "montant": 166.5,
  "canal": "mobile",
  "ville": "Agadir",
  "pays": "MA",
  "type_carte": "debit"
}
```

### CSV-to-JSON Field Mapping (`transactions_50000.csv` -> Kafka `transactions`)

| CSV Column | CSV Type | Kafka JSON Key | JSON Type | Spark StructType | Validation Rule at Stream Entry |
|---|---|---|---|---|---|
| `id_transaction` | `str` | `id_transaction` | `string` | `StringType()` | Non-null, non-empty, unique within watermark |
| `ts` | `str` | `ts` | `string` | `StringType()` -> `event_ts: TimestampType()` | Non-null; parses as `yyyy-MM-dd['T'|' ']HH:mm:ss` |
| `id_client` | `str` | `id_client` | `string` | `StringType()` | Non-null, non-empty (also used as Kafka record key) |
| `id_commercant` | `str` | `id_commercant` | `string` | `StringType()` | Non-null, non-empty |
| `categorie` | `str` | `categorie` | `string` | `StringType()` | Non-null, non-empty (10 known categories) |
| `montant` | `float64` | `montant` | `number` | `DoubleType()` | Non-null, finite numeric, **`> 0.0`** |
| `canal` | `str` | `canal` | `string` | `StringType()` | Non-null, non-empty (`carte_presente`, `distributeur`, `en_ligne`, `mobile`) |
| `ville` | `str` | `ville` | `string` | `StringType()` | Non-null, non-empty |
| `pays` | `str` | `pays` | `string` | `StringType()` | Non-null, non-empty (`MA`, `FR`, `ES`, `US`, `AE`, `TR`) |
| `type_carte` | `str` | `type_carte` | `string` | `StringType()` | Non-null, non-empty (`debit`, `credit`, `prepayee`) |
| `is_fraud` | `int64` | **STRIPPED** | **N/A** | **NEVER IN STREAM** | Written by `replay.py` to local side file `data/eval_labels.csv` only |

### Topic 2: `alertes`
- **Partitions**: `3` | **Replication factor**: `1`
- **Message Key**: `id_client` (UTF-8 string)
- **Payload Schema (`alertes`)**:
```json
{
  "id_transaction": "00000000-0000-0000-1ac8-c067df258e48",
  "ts": "2026-01-01T00:08:55",
  "scored_at": "2026-12-17T16:20:01.123Z",
  "id_client": "C003093",
  "id_commercant": "M00218",
  "categorie": "sante",
  "montant": 166.5,
  "canal": "mobile",
  "ville": "Agadir",
  "pays": "MA",
  "type_carte": "debit",
  "fraud_probability": 0.8742,
  "threshold": 0.35,
  "is_alert": 1
}
```

---

## 4. Frozen HDFS Paths & Partitioning

All HDFS paths reside under `hdfs://namenode:9000`:

| Layer / Role | HDFS Path | Format & Partitioning | Producer -> Consumer |
|---|---|---|---|
| Raw Reference & Batch Uploads | `/datalake/raw/clients/clients.csv`<br>`/datalake/raw/commercants/commercants.csv`<br>`/datalake/raw/transactions/transactions_50000.csv`<br>`/datalake/raw/sale/transactions_sale.jsonl`<br>`/datalake/raw/paysim/paysim.csv` | CSV / JSONL (immutable raw landing) | `upload_raw_to_hdfs.sh` -> Pig, MapReduce, Spark ML |
| **Bronze** (Raw Stream Archive) | `/datalake/bronze/transactions` | Parquet, partitioned by `ingest_date=YYYY-MM-DD` (exact unparsed schema: `raw_json: string`, `kafka_key: string`, `kafka_partition: int`, `kafka_offset: bigint`, `kafka_ts: timestamp`, `ingest_date: string`; corrupted & duplicate lines preserved as-is) | `streaming/bronze_writer.py` (`fraud-spark`) -> Pig / Hive Bronze |
| **Quarantine** (Rejected Stream/Batch Rows) | `/datalake/bronze/quarantine` | Parquet, partitioned by `dt=YYYY-MM-DD` (`raw_value`, `rejection_reason`, `ingested_at`) | `streaming/fraud_scorer.py` & Pig -> Audit |
| **Silver** (Cleaned, Validated, Deduplicated) | `/datalake/silver/transactions`<br>`/datalake/silver/paysim` | Parquet / Tab-delimited clean partitions by `dt=YYYY-MM-DD` | Pig / MapReduce / Spark -> Hive Silver |
| **Gold** (Scored Transactions & Aggregations) | `/datalake/gold/scored_transactions`<br>`/datalake/gold/daily_kpis` | Parquet, partitioned by `dt=YYYY-MM-DD` | `streaming/fraud_scorer.py` & Batch -> Hive Gold |
| **Models** | `/models/fraud_model`<br>`/models/fraud_model_meta.json` | Spark ML `PipelineModel` + JSON metadata (threshold, metrics, feature list) | `ml/train_model.py` -> `streaming/fraud_scorer.py` |
| **Checkpoints** | `/checkpoints/bronze`<br>`/checkpoints/scorer` | Spark Structured Streaming state & offset checkpoints | Spark Structured Streaming (`fraud-spark`) |

---

## 5. Frozen HBase Operational Schema

- **Thrift1 Endpoint**: `hbase:9090` (inside `fraud-net`, e.g. `fraud-spark`) / `localhost:9090` (from host, e.g. `dashboard/app.py`), accessed via Python `happybase==1.2.0`.
- **ZooKeeper Quorum (Java/Hive HBaseStorageHandler)**: `hbase:2181`.

1. **Table `alertes`**:
   - **RowKey**: `<reverse_epoch_ms>_<id_transaction>` (enables instant top-N latest alert scans in `< 50 ms` for Streamlit).
   - **Column Families**:
     - `tx`: `id_transaction`, `ts`, `id_client`, `id_commercant`, `categorie`, `montant`, `canal`, `ville`, `pays`, `type_carte`
     - `score`: `fraud_probability`, `threshold`, `kafka_ts_ms`, `scored_at_ms`, `scored_at`, `latency_ms`
2. **Table `profils`** (authoritative cell layout: `docs/profils_schema.md`):
   - **RowKey**: `<id_client>` (e.g. `C003093`)
   - **Column Families**:
     - `ref`: `ville`, `segment`, `date_inscription`, `age`
     - `stats`: `tx_count`, `total_montant`, `avg_montant`, `max_montant`, `last_ts`, `last_ville`, `last_pays`, `alert_count`

---

## 6. End-to-End Latency Measurement Contract (`< 5 s` SLA)

Because the JSON payload field `ts` is a synthetic historical event timestamp (`2026-01-01` .. `2026-06-30`), real-time pipeline latency is NEVER computed from `ts`. Instead:

- **`t0` (`kafka_ts_ms`)**: The **Kafka record timestamp** (`CREATE_TIME`, epoch milliseconds) assigned when `generator/replay.py` publishes the message to `transactions` (captured in Spark via `CAST(timestamp AS DOUBLE) * 1000` / `kafka_ts` and recorded in `data/eval/injected_fraud_ids.csv`).
- **`t1` (`scored_at_ms`)**: Captured in `streaming/fraud_scorer.py` inside the `foreachBatch` sink (`int(time.time() * 1000)`) **immediately after** `hbase_table("alertes").put(...)` commits the alert row via HBase Thrift (`hbase:9090`).
- **Stored & Displayed Latency**: Both `score:kafka_ts_ms` (`t0`), `score:scored_at_ms` (`t1`), and `score:latency_ms` (`t1 - t0`) are persisted on every row in HBase `alertes`, allowing the Streamlit dashboard and evaluation script to audit `t1 - t0 < 5000 ms` per alert.
