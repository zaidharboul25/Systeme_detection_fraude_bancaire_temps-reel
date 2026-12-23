-- ============================================================================
-- Step 3.4: Hive External Warehouse Tables (Silver, Rejects, Gold, Isolated Labels)
-- All transactional tables are EXTERNAL over HDFS /datalake/* and contain NO is_fraud.
-- ============================================================================

CREATE DATABASE IF NOT EXISTS fraud_dw;
USE fraud_dw;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.exec.max.dynamic.partitions=1000;
SET hive.exec.max.dynamic.partitions.pernode=1000;
SET hive.msck.path.validation=ignore;

-- 1. Silver Cleaned & Enriched Transactions (partitioned by payload day = YYYY-MM-DD)
DROP TABLE IF EXISTS silver_transactions;
CREATE EXTERNAL TABLE silver_transactions (
    id_transaction        STRING,
    ts                    STRING,
    id_client             STRING,
    id_commercant         STRING,
    categorie             STRING,
    montant               DOUBLE,
    canal                 STRING,
    ville                 STRING,
    pays                  STRING,
    type_carte            STRING,
    ville_client          STRING,
    segment_client        STRING,
    date_inscription      STRING,
    age_client            INT,
    categorie_commercant  STRING,
    ville_commercant      STRING,
    tx_in_minute          BIGINT,
    is_burst              INT
)
PARTITIONED BY (day STRING)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/datalake/silver/transactions';

SET hive.msck.repair.batch.size=50;  -- 730 daily partitions (999 clients): one big metastore call times out
MSCK REPAIR TABLE silver_transactions;

-- 2. Silver Rejected / Quarantined Records (from Pig regex validation)
DROP TABLE IF EXISTS silver_rejects;
CREATE EXTERNAL TABLE silver_rejects (
    reject_reason STRING,
    raw_json      STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/datalake/silver/rejects';

-- 3. Gold Daily KPIs (external table partitioned by day)
DROP TABLE IF EXISTS gold_daily_kpis;
CREATE EXTERNAL TABLE gold_daily_kpis (
    tx_count           BIGINT,
    total_montant      DOUBLE,
    avg_montant        DOUBLE,
    burst_tx_count     BIGINT,
    foreign_tx_count   BIGINT,
    night_tx_count     BIGINT
)
PARTITIONED BY (day STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/datalake/gold/daily_kpis';

INSERT OVERWRITE TABLE gold_daily_kpis PARTITION (day)
SELECT
    COUNT(*) AS tx_count,
    ROUND(SUM(montant), 2) AS total_montant,
    ROUND(AVG(montant), 2) AS avg_montant,
    SUM(CASE WHEN is_burst = 1 THEN 1 ELSE 0 END) AS burst_tx_count,
    SUM(CASE WHEN pays <> 'MA' THEN 1 ELSE 0 END) AS foreign_tx_count,
    SUM(CASE WHEN (HOUR(CAST(ts AS TIMESTAMP)) >= 22 OR HOUR(CAST(ts AS TIMESTAMP)) < 6) THEN 1 ELSE 0 END) AS night_tx_count,
    day
FROM silver_transactions
GROUP BY day;

-- 4. Isolated Ground-Truth Training Labels (ONLY used by ml/, NEVER joined into Silver/Gold)
DROP TABLE IF EXISTS train_labels;
CREATE EXTERNAL TABLE train_labels (
    id_transaction STRING,
    is_fraud       INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/datalake/raw/labels'
TBLPROPERTIES ('skip.header.line.count'='1');
