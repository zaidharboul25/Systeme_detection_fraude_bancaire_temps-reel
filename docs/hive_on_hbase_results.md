# Hive on HBase results (Step 5c, item 4)

Generated 2026-12-21 22:29 by `python hive/run_hbase_queries.py` against HBase `alertes` after a test-period replay (view `fraud_dw.alertes_v`, DDL in `hive/hbase_alertes.hql`).

## `hbase_01_alerts_per_day.hql`

```sql
-- Alerts per payload day (amounts in MAD)
SELECT day, count(*) AS alerts, sum(CASE WHEN severity = 'high' THEN 1 ELSE 0 END) AS high_alerts,
       CAST(sum(montant_mad) AS DECIMAL(14, 2)) AS total_mad
FROM fraud_dw.alertes_v
GROUP BY day
ORDER BY day;
```

| day | alerts | high_alerts | total_mad |
|---|---|---|---|
| 2026-06-04 | 10 | 9 | 6363.17 |
| 2026-06-05 | 5 | 5 | 4120.41 |
| 2026-06-06 | 12 | 11 | 7471.96 |
| 2026-06-07 | 15 | 13 | 9786.65 |
| 2026-06-08 | 7 | 7 | 5341.01 |
| 2026-06-10 | 1 | 0 | 19.64 |
| 2026-06-11 | 3 | 2 | 819.02 |
| 2026-06-12 | 10 | 7 | 6127.03 |
| 2026-06-13 | 14 | 13 | 8494.77 |
| 2026-06-14 | 25 | 22 | 13736.24 |
| 2026-06-15 | 14 | 12 | 6126.45 |
| 2026-06-16 | 5 | 2 | 2280.79 |
| 2026-06-17 | 20 | 20 | 11527.90 |
| 2026-06-18 | 14 | 14 | 9497.47 |
| 2026-06-19 | 7 | 7 | 4105.47 |
| 2026-06-20 | 9 | 5 | 6750.81 |
| 2026-06-21 | 5 | 5 | 3060.01 |
| 2026-06-22 | 5 | 4 | 2837.92 |
| 2026-06-23 | 15 | 14 | 8252.69 |
| 2026-06-24 | 33 | 29 | 19567.53 |
| 2026-06-25 | 27 | 26 | 13779.83 |
| 2026-06-26 | 14 | 13 | 8427.60 |
| 2026-06-27 | 14 | 13 | 8400.95 |
| 2026-06-28 | 13 | 11 | 5712.12 |
| 2026-06-29 | 4 | 3 | 2577.14 |
| 2026-06-30 | 5 | 3 | 2010.73 |
| 2026-07-01 | 11 | 7 | 5604.48 |
| 2026-07-02 | 7 | 3 | 3339.41 |
| 2026-07-03 | 5 | 4 | 1540.38 |
| 2026-07-04 | 14 | 12 | 6261.73 |
| 2026-07-05 | 27 | 25 | 13401.68 |
| 2026-07-06 | 18 | 17 | 8380.92 |
| 2026-07-07 | 14 | 13 | 7655.41 |
| 2026-07-08 | 20 | 18 | 12028.88 |
| 2026-07-09 | 3 | 3 | 1620.67 |
| 2026-07-12 | 3 | 2 | 1455.85 |
| 2026-07-13 | 5 | 5 | 2674.55 |
| 2026-07-14 | 14 | 13 | 10697.09 |
| 2026-07-15 | 37 | 34 | 21110.21 |
| 2026-07-16 | 6 | 4 | 4529.41 |
| 2026-07-17 | 10 | 10 | 7050.04 |
| 2026-07-18 | 4 | 2 | 1160.42 |
| 2026-07-19 | 3 | 1 | 1481.50 |
| 2026-07-20 | 2 | 1 | 317.48 |
| 2026-07-21 | 9 | 9 | 4992.31 |
| 2026-07-22 | 16 | 15 | 6491.73 |
| 2026-07-23 | 4 | 4 | 2376.22 |
| 2026-07-24 | 8 | 7 | 5747.40 |
| 2026-07-25 | 11 | 10 | 4388.83 |
| 2026-07-26 | 17 | 14 | 8141.05 |
| 2026-07-27 | 8 | 8 | 4938.86 |
| 2026-07-28 | 1 | 0 | 21.96 |
| 2026-07-29 | 14 | 11 | 7976.73 |
| 2026-07-30 | 7 | 7 | 3617.84 |
| 2026-07-31 | 13 | 12 | 5885.72 |
| 2026-08-01 | 3 | 3 | 2170.91 |
| 2026-08-02 | 7 | 6 | 4214.87 |
| 2026-08-03 | 13 | 13 | 7304.83 |
| 2026-08-04 | 5 | 5 | 1336.38 |
| 2026-08-05 | 4 | 4 | 1530.07 |
| 2026-08-06 | 7 | 6 | 2646.21 |
| 2026-08-07 | 1 | 0 | 283.26 |
| 2026-08-08 | 8 | 8 | 6437.84 |
| 2026-08-09 | 14 | 12 | 5540.81 |
| 2026-08-10 | 20 | 15 | 11938.23 |
| 2026-08-11 | 6 | 4 | 3390.34 |
| 2026-08-12 | 2 | 1 | 987.60 |
| 2026-08-13 | 10 | 9 | 7832.69 |
| 2026-08-14 | 4 | 4 | 2475.89 |
| 2026-08-15 | 15 | 14 | 8396.91 |
| 2026-08-16 | 29 | 26 | 18735.19 |
| 2026-08-17 | 24 | 22 | 11969.44 |
| 2026-08-18 | 8 | 7 | 3366.95 |
| 2026-08-20 | 1 | 0 | 18.44 |
| 2026-08-21 | 11 | 10 | 5715.88 |
| 2026-08-22 | 16 | 14 | 12420.00 |
| 2026-08-23 | 4 | 4 | 2294.36 |
| 2026-08-24 | 4 | 3 | 1657.19 |
| 2026-08-25 | 13 | 12 | 6644.76 |
| 2026-08-26 | 16 | 16 | 10639.62 |
| 2026-08-27 | 11 | 9 | 5495.44 |
| 2026-08-28 | 25 | 24 | 15916.64 |
| 2026-08-29 | 13 | 11 | 8692.23 |
| 2026-08-30 | 1 | 1 | 10.97 |
| 2026-08-31 | 14 | 8 | 7170.47 |
| 2026-09-01 | 15 | 11 | 6399.58 |
| 2026-09-02 | 8 | 6 | 4699.51 |
| 2026-09-03 | 11 | 11 | 5524.19 |
| 2026-09-04 | 14 | 12 | 8471.83 |
| 2026-09-05 | 12 | 10 | 8384.71 |
| 2026-09-06 | 14 | 13 | 9124.60 |
| 2026-09-07 | 3 | 2 | 2655.30 |
| 2026-09-08 | 7 | 6 | 3985.34 |
| 2026-09-09 | 3 | 0 | 746.20 |
| 2026-09-10 | 9 | 8 | 4193.89 |
| 2026-09-11 | 7 | 7 | 5009.04 |

## `hbase_02_alerts_per_severity.hql`

```sql
-- Alerts per severity
SELECT severity, count(*) AS alerts, round(avg(proba), 4) AS avg_proba, round(min(proba), 4) AS min_proba,
       round(max(proba), 4) AS max_proba, CAST(avg(montant_mad) AS DECIMAL(12, 2)) AS avg_mad
FROM fraud_dw.alertes_v
GROUP BY severity
ORDER BY severity;
```

| severity | alerts | avg_proba | min_proba | max_proba | avg_mad |
|---|---|---|---|---|---|
| alert | 131 | 0.5723 | 0.2901 | 0.8102 | 403.76 |
| high | 898 | 0.9847 | 0.8247 | 1.0 | 585.32 |

## `hbase_03_alerts_by_category_channel.hql`

```sql
-- Alerts per merchant category and channel
SELECT categorie, canal, count(*) AS alerts, CAST(sum(montant_mad) AS DECIMAL(14, 2)) AS total_mad
FROM fraud_dw.alertes_v
GROUP BY categorie, canal
ORDER BY alerts DESC, categorie, canal
LIMIT 20;
```

| categorie | canal | alerts | total_mad |
|---|---|---|---|
| shopping_net | en_ligne | 272 | 268656.35 |
| grocery_pos | carte_presente | 257 | 80115.52 |
| misc_net | en_ligne | 135 | 109108.45 |
| shopping_pos | carte_presente | 103 | 94364.52 |
| gas_transport | carte_presente | 88 | 1019.46 |
| misc_pos | carte_presente | 28 | 5288.41 |
| personal_care | carte_presente | 26 | 665.20 |
| entertainment | carte_presente | 23 | 11498.21 |
| home | carte_presente | 22 | 5675.13 |
| kids_pets | carte_presente | 22 | 432.51 |
| grocery_net | en_ligne | 20 | 232.20 |
| health_fitness | carte_presente | 13 | 243.67 |
| food_dining | carte_presente | 10 | 1125.09 |
| travel | carte_presente | 10 | 87.96 |

## `hbase_04_top_clients_by_alerts.hql`

```sql
-- Top 10 clients by number of alerts
SELECT id_client, count(*) AS alerts, sum(CASE WHEN severity = 'high' THEN 1 ELSE 0 END) AS high_alerts,
       CAST(sum(montant_mad) AS DECIMAL(14, 2)) AS total_mad, round(max(proba), 4) AS max_proba
FROM fraud_dw.alertes_v
GROUP BY id_client
ORDER BY alerts DESC, id_client
LIMIT 10;
```

| id_client | alerts | high_alerts | total_mad | max_proba |
|---|---|---|---|---|
| C000740 | 19 | 16 | 11037.92 | 0.9998 |
| C000887 | 17 | 14 | 10129.11 | 0.9992 |
| C000906 | 16 | 15 | 6521.99 | 0.9999 |
| C000155 | 15 | 13 | 5758.42 | 0.9995 |
| C000071 | 14 | 14 | 9793.38 | 1.0 |
| C000320 | 14 | 12 | 5803.58 | 0.9999 |
| C000471 | 14 | 13 | 6223.56 | 0.9994 |
| C000625 | 14 | 14 | 11641.22 | 0.9999 |
| C000973 | 14 | 13 | 6863.58 | 0.9998 |
| C000252 | 13 | 13 | 8059.27 | 0.9998 |

## `hbase_05_latency_distribution.hql`

```sql
-- Distribution of the stored latency_ms (t1 - t0) of the alerts
SELECT count(*) AS alerts, min(latency_ms) AS min_ms,
       CAST(percentile(latency_ms, 0.5) AS BIGINT) AS p50_ms, CAST(percentile(latency_ms, 0.95) AS BIGINT) AS p95_ms,
       CAST(percentile(latency_ms, 0.99) AS BIGINT) AS p99_ms, max(latency_ms) AS max_ms,
       sum(CASE WHEN latency_ms <  1000 THEN 1 ELSE 0 END) AS lt_1s,
       sum(CASE WHEN latency_ms >= 1000 AND latency_ms < 2000 THEN 1 ELSE 0 END) AS s1_2,
       sum(CASE WHEN latency_ms >= 2000 AND latency_ms < 3000 THEN 1 ELSE 0 END) AS s2_3,
       sum(CASE WHEN latency_ms >= 3000 AND latency_ms < 5000 THEN 1 ELSE 0 END) AS s3_5,
       sum(CASE WHEN latency_ms >= 5000 THEN 1 ELSE 0 END) AS ge_5s
FROM fraud_dw.alertes_v;
```

| alerts | min_ms | p50_ms | p95_ms | p99_ms | max_ms | lt_1s | s1_2 | s2_3 | s3_5 | ge_5s |
|---|---|---|---|---|---|---|---|---|---|---|
| 1029 | -56 | 1334 | 2425 | 3887 | 4313 | 278 | 602 | 133 | 16 | 0 |

## Cross-check

| Source | alerts |
|---|---:|
| Hive (`alertes_hbase`) | 1029 |
| HBase `alertes` scan | 1029 |
| Kafka `alertes` topic since the last reset (end offsets - start offsets) | 1029 |

**EQUAL**
