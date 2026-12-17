# Model Input Contract (v1)

The target is `is_fraud` from the isolated `train_labels` table. It is never an input. `id_transaction`, `id_client`, `id_commercant`, `ts`, labels, and any label-derived values are excluded from the model matrix. The 25 `docs/features.md` features are used, with raw Kafka `ville` added as an allowed transaction field. The burst flag is diagnostic-only and is not a model input because it is absent from the frozen feature catalog and HBase `profils` state.

## Exact Inputs

All numeric inputs are cast to Spark `DoubleType` before imputation. Categoricals are `StringType`.

| Input | Type | Streaming computation |
|---|---|---|
| `montant` | numeric | Kafka `montant`, cast to double. |
| `log_montant` | numeric | `math.log1p(montant)`. |
| `hour_of_day` | numeric | Hour `0..23` parsed from Kafka `ts`. |
| `day_of_week` | numeric | Hive-compatible weekday from `ts`, `1=Sunday` through `7=Saturday`. |
| `is_night_tx` | numeric | `1` when `hour_of_day` is between 0 and 5 inclusive, else `0`. |
| `is_foreign_country` | numeric | `1` when Kafka `pays != 'MA'`, else `0`. |
| `is_away_from_home_city` | numeric | `1` when Kafka `ville` differs from HBase `profils.ref:ville`, else `0`. |
| `is_merchant_cat_mismatch` | numeric | `1` when Kafka `categorie` differs from the broadcast merchant category for `id_commercant`, else `0`. |
| `age_client` | numeric | HBase `profils.ref:age`, cast to double. |
| `account_tenure_days` | numeric | Days between Kafka event date and HBase `profils.ref:date_inscription`. |
| `prior_tx_count` | numeric | HBase `profils.stats:tx_count`, read before current-event update; default `0`. |
| `prior_avg_amount` | numeric | `stats:total_montant / stats:tx_count`, before update; default `0.0` if count is zero. |
| `avg_amount_prev_5` | numeric | Mean of the last up to five prior amounts in `stats:recent_24h_json`; default `0.0`. |
| `max_amount_prev_5` | numeric | Maximum of the last up to five prior amounts in `stats:recent_24h_json`; default `0.0`. |
| `amount_to_prev5_ratio` | numeric | `montant / avg_amount_prev_5` when the mean is positive, else `1.0`. |
| `time_since_prev_tx_sec` | numeric | Current event epoch seconds minus HBase `stats:last_ts_epoch`; default `999999`. |
| `is_city_changed_vs_prev` | numeric | `1` when a prior transaction exists and Kafka `ville` differs from `stats:last_ville`, else `0`. |
| `tx_count_prev_1h` | numeric | Count of prior `recent_24h_json` entries within 3600 seconds; default `0`. |
| `tx_count_prev_24h` | numeric | Count of prior `recent_24h_json` entries within 86400 seconds; default `0`. |
| `distinct_cities_prev_24h` | numeric | Distinct prior cities in `recent_24h_json` within 86400 seconds; default `0`. |
| `categorie` | categorical | Incoming Kafka `categorie`. |
| `canal` | categorical | Incoming Kafka `canal`. |
| `pays` | categorical | Incoming Kafka `pays`. |
| `type_carte` | categorical | Incoming Kafka `type_carte`. |
| `segment_client` | categorical | HBase `profils.ref:segment`. |
| `ville` | categorical | Incoming Kafka `ville`. |

## Preprocessing Contract

1. Cast numeric inputs to `DoubleType`; fit Spark `Imputer(strategy="median")` on the training split only. The imputer's learned medians are part of the saved pipeline.
2. Apply one `StringIndexer(handleInvalid="keep")` per categorical input. Fit on the training split only; unseen and null categories map to the reserved invalid index.
3. Apply `OneHotEncoder(handleInvalid="keep", dropLast=False)` so the reserved invalid index has a usable encoded column at scoring time.
4. Assemble imputed numeric columns and encoded categorical columns with `VectorAssembler(handleInvalid="keep")`.
5. Apply `StandardScaler(withMean=False, withStd=True)` to preserve sparse vectors. All fitted stages are saved in the winning `PipelineModel` and reused unchanged for scoring.

The model input set is exactly the 26 fields listed above. No other transaction, profile, identifier, burst, or target fields may be assembled into the feature vector.
