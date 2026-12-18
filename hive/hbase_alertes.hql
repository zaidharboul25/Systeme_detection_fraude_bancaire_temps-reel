-- Hive on HBase over `alertes` (docs/alertes_schema.md). Run: docker exec fraud-hive /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000 -f /workspace/hive/hbase_alertes.hql
CREATE DATABASE IF NOT EXISTS fraud_dw;
USE fraud_dw;

DROP VIEW IF EXISTS alertes_v;
DROP TABLE IF EXISTS alertes_hbase;

-- Integers/doubles are stored by the scorer as big-endian binary, so every numeric column is mapped with #b.
CREATE EXTERNAL TABLE alertes_hbase (
  rowkey          STRING,
  id_transaction  STRING,
  id_client       STRING,
  montant_cents   BIGINT,
  categorie       STRING,
  canal           STRING,
  ville           STRING,
  pays            STRING,
  ts              STRING,
  proba           DOUBLE,
  severity        STRING,
  threshold       DOUBLE,
  kafka_ts_ms     BIGINT,
  scored_at_ms    BIGINT,
  latency_ms      BIGINT
)
STORED BY 'org.apache.hadoop.hive.hbase.HBaseStorageHandler'
WITH SERDEPROPERTIES (
  'hbase.columns.mapping' = ':key,tx:id_transaction,tx:id_client,tx:montant_cents#b,tx:categorie,tx:canal,tx:ville,tx:pays,tx:ts,score:proba#b,score:severity,score:threshold#b,score:kafka_ts_ms#b,score:scored_at_ms#b,score:latency_ms#b'
)
TBLPROPERTIES ('hbase.table.name' = 'alertes');

-- Row key = <id_client>#<reversed_ts 13 digits>#<id_transaction>; reversed_ts = 9999999999999 - payload_epoch_ms.
CREATE VIEW alertes_v AS
SELECT
  split(rowkey, '#')[0]                                         AS id_client,
  CAST(split(rowkey, '#')[1] AS BIGINT)                         AS reversed_ts,
  split(rowkey, '#')[2]                                         AS id_transaction,
  CAST(from_unixtime(CAST((9999999999999 - CAST(split(rowkey, '#')[1] AS BIGINT)) / 1000 AS BIGINT)) AS TIMESTAMP) AS payload_ts,
  CAST(substr(ts, 1, 10) AS DATE)                               AS day,
  CAST(montant_cents / 100.0 AS DECIMAL(12, 2))                 AS montant_mad,
  categorie, canal, ville, pays, proba, severity, threshold,
  kafka_ts_ms, scored_at_ms, latency_ms
FROM alertes_hbase;
