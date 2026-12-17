-- ============================================================================
-- Step 3.5: Leak-Free AS-OF Gold Behavioural Feature Table (gold_client_features)
-- HARD RULES ENFORCED:
--   1. NO is_fraud or label-derived column anywhere in this script or table.
--   2. Strictly past AS-OF windows only (1 PRECEDING / prev.ts_epoch < curr.ts_epoch);
--      current and future rows are NEVER included in any historical aggregate.
--   3. Every feature matches HBase `profils` streaming state 1:1 (see docs/features.md).
-- ============================================================================

USE fraud_dw;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=1000;
SET hive.exec.max.dynamic.partitions.pernode=1000;
SET hive.auto.convert.join=true;

DROP TABLE IF EXISTS gold_client_features;
CREATE EXTERNAL TABLE gold_client_features (
    id_transaction            STRING,
    ts                        STRING,
    id_client                 STRING,
    id_commercant             STRING,
    montant                   DOUBLE,
    log_montant               DOUBLE,
    hour_of_day               INT,
    day_of_week               INT,
    is_night_tx               INT,
    is_foreign_country        INT,
    is_away_from_home_city    INT,
    is_merchant_cat_mismatch  INT,
    age_client                INT,
    account_tenure_days       INT,
    prior_tx_count            BIGINT,
    prior_avg_amount          DOUBLE,
    avg_amount_prev_5         DOUBLE,
    max_amount_prev_5         DOUBLE,
    amount_to_prev5_ratio     DOUBLE,
    time_since_prev_tx_sec    BIGINT,
    is_city_changed_vs_prev   INT,
    tx_count_prev_1h          BIGINT,
    tx_count_prev_24h         BIGINT,
    distinct_cities_prev_24h  BIGINT,
    categorie                 STRING,
    canal                     STRING,
    pays                      STRING,
    type_carte                STRING,
    segment_client            STRING
)
PARTITIONED BY (day STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/datalake/gold/features_client';

WITH base AS (
    SELECT
        id_transaction,
        ts,
        UNIX_TIMESTAMP(ts, 'yyyy-MM-dd HH:mm:ss') AS ts_epoch,
        id_client,
        id_commercant,
        categorie,
        montant,
        canal,
        ville,
        pays,
        type_carte,
        ville_client,
        segment_client,
        date_inscription,
        age_client,
        categorie_commercant,
        day
    FROM silver_transactions
),
row_windows AS (
    SELECT
        b.*,
        COUNT(*) OVER (
            PARTITION BY id_client
            ORDER BY ts_epoch, id_transaction
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS prior_tx_count,
        COALESCE(
            AVG(montant) OVER (
                PARTITION BY id_client
                ORDER BY ts_epoch, id_transaction
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ),
            0.0
        ) AS prior_avg_amount,
        COALESCE(
            AVG(montant) OVER (
                PARTITION BY id_client
                ORDER BY ts_epoch, id_transaction
                ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING
            ),
            0.0
        ) AS avg_amount_prev_5,
        COALESCE(
            MAX(montant) OVER (
                PARTITION BY id_client
                ORDER BY ts_epoch, id_transaction
                ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING
            ),
            0.0
        ) AS max_amount_prev_5,
        LAG(ts_epoch, 1) OVER (
            PARTITION BY id_client
            ORDER BY ts_epoch, id_transaction
        ) AS prev_ts_epoch,
        LAG(ville, 1) OVER (
            PARTITION BY id_client
            ORDER BY ts_epoch, id_transaction
        ) AS prev_ville
    FROM base b
),
time_windows_24h AS (
    -- Strictly past 24h / 1h lookback per transaction: prev.ts_epoch < curr.ts_epoch
    SELECT
        curr.id_transaction,
        SUM(
            CASE
                WHEN prev.id_transaction IS NOT NULL AND prev.ts_epoch >= curr.ts_epoch - 3600
                THEN 1 ELSE 0
            END
        ) AS tx_count_prev_1h,
        COUNT(prev.id_transaction) AS tx_count_prev_24h,
        COUNT(DISTINCT prev.ville) AS distinct_cities_prev_24h
    FROM base curr
    LEFT JOIN base prev
        ON curr.id_client = prev.id_client
       AND prev.ts_epoch < curr.ts_epoch
       AND prev.ts_epoch >= curr.ts_epoch - 86400
    GROUP BY curr.id_transaction
)
INSERT OVERWRITE TABLE gold_client_features PARTITION (day)
SELECT
    rw.id_transaction,
    rw.ts,
    rw.id_client,
    rw.id_commercant,
    rw.montant,
    ROUND(LN(1.0 + rw.montant), 6) AS log_montant,
    HOUR(CAST(rw.ts AS TIMESTAMP)) AS hour_of_day,
    DAYOFWEEK(CAST(rw.ts AS TIMESTAMP)) AS day_of_week,
    CASE WHEN HOUR(CAST(rw.ts AS TIMESTAMP)) BETWEEN 0 AND 5 THEN 1 ELSE 0 END AS is_night_tx,
    CASE WHEN rw.pays <> 'MA' THEN 1 ELSE 0 END AS is_foreign_country,
    CASE WHEN rw.ville <> rw.ville_client THEN 1 ELSE 0 END AS is_away_from_home_city,
    CASE WHEN rw.categorie <> rw.categorie_commercant THEN 1 ELSE 0 END AS is_merchant_cat_mismatch,
    rw.age_client,
    DATEDIFF(TO_DATE(rw.ts), TO_DATE(rw.date_inscription)) AS account_tenure_days,
    rw.prior_tx_count,
    ROUND(rw.prior_avg_amount, 4) AS prior_avg_amount,
    ROUND(rw.avg_amount_prev_5, 4) AS avg_amount_prev_5,
    ROUND(rw.max_amount_prev_5, 4) AS max_amount_prev_5,
    ROUND(
        CASE
            WHEN rw.avg_amount_prev_5 > 0.0 THEN rw.montant / rw.avg_amount_prev_5
            ELSE 1.0
        END,
        4
    ) AS amount_to_prev5_ratio,
    CASE
        WHEN rw.prev_ts_epoch IS NOT NULL THEN (rw.ts_epoch - rw.prev_ts_epoch)
        ELSE 999999L
    END AS time_since_prev_tx_sec,
    CASE
        WHEN rw.prev_ville IS NOT NULL AND rw.ville <> rw.prev_ville THEN 1
        ELSE 0
    END AS is_city_changed_vs_prev,
    COALESCE(tw.tx_count_prev_1h, 0L) AS tx_count_prev_1h,
    COALESCE(tw.tx_count_prev_24h, 0L) AS tx_count_prev_24h,
    COALESCE(tw.distinct_cities_prev_24h, 0L) AS distinct_cities_prev_24h,
    rw.categorie,
    rw.canal,
    rw.pays,
    rw.type_carte,
    rw.segment_client,
    rw.day
FROM row_windows rw
JOIN time_windows_24h tw
    ON rw.id_transaction = tw.id_transaction;
