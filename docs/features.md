# Leak-Free AS-OF Feature Specification (`Step 3` -> `ML v2` & `Streaming`)

All behavioural and contextual features used by `/models/v2` obey three strict invariants:

1. **Zero Label Leakage & No Generator Artifacts**: Neither `is_fraud` nor any target-encoded / label-derived statistic exists in Bronze, Silver, or `gold_client_features`. Furthermore, `is_merchant_cat_mismatch` (`categorie != categorie_commercant`) was audited in Step 4b as a synthetic generator artifact (`282/750` frauds vs `0/49,250` legitimate transactions) and **removed from all active model inputs** in `v2` (`categorie` itself is retained). Ground-truth labels live exclusively in the isolated external table `train_labels (id_transaction, is_fraud)` consumed only by `ml/`.
2. **Strictly Past (`AS-OF`) Window Semantics**: Every historical aggregate for transaction $i$ at timestamp $t_i$ uses only prior transactions $j$ of the same `id_client` with $t_j < t_i$ (or `ROWS BETWEEN ... AND 1 PRECEDING`). Current and future rows are never included.
3. **1:1 Streaming Reproducibility from HBase `profils`**: Every active `v2` model input is computable in `< 5 ms` inside `streaming/fraud_scorer.py` by reading the client's HBase `profils` row **before** mutating the profile with the current event (no merchant reference join needed at scoring time).

---

## 1. HBase `profils` State Layout Used at Streaming Time

> **Authoritative layout: `docs/profils_schema.md`** (cents/double encodings and cell names differ from the sketch below).

RowKey: `<id_client>` (e.g. `C003093`)

- **`ref` column family** (seeded from `clients.csv`):
  - `ref:ville` (`ville_client`), `ref:segment` (`segment_client`), `ref:date_inscription`, `ref:age` (`age_client`)
- **`stats` column family** (updated atomically per scored transaction **after** feature extraction):
  - `stats:tx_count`: total prior validated transactions (`BIGINT`)
  - `stats:total_montant`: cumulative sum of prior `montant` (`DOUBLE`)
  - `stats:last_ts_epoch`: epoch seconds of most recent prior transaction (`BIGINT`)
  - `stats:last_ville`: city of most recent prior transaction (`STRING`)
  - `stats:recent_24h_json`: compact JSON ring buffer of prior events within the last 24h (and always retaining at least the last 5 events): `[{"ts": 1767226135, "amt": 166.5, "city": "Agadir"}, ...]`

---

## 2. Active `v2` Model Input Feature Catalog (25 Features)

| # | Feature Name | Type | Batch Source (`gold_client_features` / Tx) | Real-Time Computation (`streaming/fraud_scorer.py` + HBase `profils`) | Cold-Start Default (1st Tx) |
|---:|---|---|---|---|---|
| 1 | `montant` | `DOUBLE` | Raw validated transaction amount (`> 0`). | Incoming Kafka JSON `montant`. | Event value |
| 2 | `log_montant` | `DOUBLE` | `LN(1.0 + montant)` to compress heavy right tail. | `math.log1p(montant)`. | Event value |
| 3 | `hour_of_day` | `INT` | `HOUR(ts)` (`0..23`) from normalized payload timestamp. | `event_ts.hour` (`0..23`). | Event value |
| 4 | `day_of_week` | `INT` | `DAYOFWEEK(ts)` (`1..7`). | Hive-compatible day-of-week (`1=Sun .. 7=Sat`). | Event value |
| 5 | `is_night_tx` | `INT` | `1` if `HOUR(ts) BETWEEN 0 AND 5` else `0`. | `1` if `0 <= event_ts.hour <= 5` else `0`. | `0` or `1` |
| 6 | `is_foreign_country` | `INT` | `1` if `pays != 'MA'` else `0`. | `1` if `pays != 'MA'` else `0`. | `0` or `1` |
| 7 | `is_away_from_home_city` | `INT` | `1` if `ville != ville_client` else `0`. | `1` if `tx.ville != profils['ref:ville']` else `0`. | `0` or `1` |
| 8 | `age_client` | `INT` | Client age from `clients.csv`. | `int(profils['ref:age'])`. | Reference value |
| 9 | `account_tenure_days` | `INT` | `DATEDIFF(TO_DATE(ts), TO_DATE(date_inscription))`. | `(event_date - date_inscription).days`. | Reference value |
| 10 | `prior_tx_count` | `BIGINT` | `COUNT(*) OVER (PARTITION BY id_client ORDER BY ts_epoch, id_transaction ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)`. | `int(profils.get('stats:tx_count', 0))` read **before** update. | `0` |
| 11 | `prior_avg_amount` | `DOUBLE` | `AVG(montant) OVER (... ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)`. | `total_montant / tx_count` from `profils` before update. | `0.0` |
| 12 | `avg_amount_prev_5` | `DOUBLE` | `AVG(montant) OVER (... ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING)`. | Mean of last `<= 5` `amt` values in `stats:recent_24h_json`. | `0.0` |
| 13 | `max_amount_prev_5` | `DOUBLE` | `MAX(montant) OVER (... ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING)`. | Max of last `<= 5` `amt` values in `stats:recent_24h_json`. | `0.0` |
| 14 | `amount_to_prev5_ratio` | `DOUBLE` | `montant / avg_amount_prev_5` when `avg_amount_prev_5 > 0` else `1.0`. | `montant / avg_amount_prev_5` if `avg_amount_prev_5 > 0` else `1.0`. | `1.0` |
| 15 | `time_since_prev_tx_sec` | `BIGINT` | `ts_epoch - LAG(ts_epoch, 1) OVER (PARTITION BY id_client ORDER BY ts_epoch, id_transaction)`. | `curr_epoch - int(profils['stats:last_ts_epoch'])` if `tx_count > 0` else `999999`. | `999999` |
| 16 | `is_city_changed_vs_prev` | `INT` | `1` if `LAG(ville, 1) IS NOT NULL AND ville != LAG(ville, 1)` else `0`. | `1` if `tx_count > 0 and ville != profils['stats:last_ville']` else `0`. | `0` |
| 17 | `tx_count_prev_1h` | `BIGINT` | Count of client's prior rows with `ts_epoch - 3600 <= prev.ts_epoch < ts_epoch`. | Count of entries in `recent_24h_json` with `0 < curr_epoch - e['ts'] <= 3600`. | `0` |
| 18 | `tx_count_prev_24h` | `BIGINT` | Count of client's prior rows with `ts_epoch - 86400 <= prev.ts_epoch < ts_epoch`. | Count of entries in `recent_24h_json` with `0 < curr_epoch - e['ts'] <= 86400`. | `0` |
| 19 | `distinct_cities_prev_24h` | `BIGINT` | Distinct `prev.ville` across prior rows with `ts_epoch - 86400 <= prev.ts_epoch < ts_epoch`. | `len({e['city'] for e in recent_24h_json if 0 < curr_epoch - e['ts'] <= 86400})`. | `0` |
| 20 | `categorie` | `STRING` | Categorical (`StringIndexer` + `OneHotEncoder` in Spark ML Pipeline). | Incoming Kafka JSON `categorie`. | Event value |
| 21 | `canal` | `STRING` | Categorical (`carte_presente`, `distributeur`, `en_ligne`, `mobile`). | Incoming Kafka JSON `canal`. | Event value |
| 22 | `pays` | `STRING` | Categorical (`MA`, `FR`, `ES`, `US`, `AE`, `TR`). | Incoming Kafka JSON `pays`. | Event value |
| 23 | `type_carte` | `STRING` | Categorical (`debit`, `credit`, `prepayee`). | Incoming Kafka JSON `type_carte`. | Event value |
| 24 | `segment_client` | `STRING` | Categorical (`standard`, `premium`, `jeune`, `senior`) from `clients.csv`. | `profils['ref:segment']`. | Reference value |
| 25 | `ville` | `STRING` | Categorical transaction city (`8` cities). | Incoming Kafka JSON `ville`. | Event value |

> **Removed from model inputs (`Step 4c`)**: `is_merchant_cat_mismatch` remains materialized as an audit column in Hive `gold_client_features` from Step 3, but is explicitly dropped in `ml/train.py` (`gold.drop("is_merchant_cat_mismatch")`) and excluded from `/models/v2` and streaming scoring.

---

## 3. Label Isolation Architecture

```text
/datalake/silver/transactions (no labels)
        │
        ▼  (hive/features_client.hql — strictly past AS-OF windows)
/datalake/gold/features_client (gold_client_features, partitioned by day — NO is_fraud)
        │
        ├───────────────────────────┐
        │                           │  (INNER JOIN on id_transaction ONLY inside ml/train.py,
        │                           │   with is_merchant_cat_mismatch dropped)
        │                    train_labels (/datalake/raw/labels/train_labels.csv)
        ▼                           ▼
  Hive Analytics             Spark MLlib Training -> /models/v2 (active_model=true)
```
