# Hive on HBase results (Step 5c, item 4)

Generated 2026-12-18 14:24 by `python hive/run_hbase_queries.py` against HBase `alertes` after a test-period replay (view `fraud_dw.alertes_v`, DDL in `hive/hbase_alertes.hql`).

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
| 2026-06-04 | 14 | 10 | 6331.52 |
| 2026-06-05 | 13 | 7 | 12115.41 |
| 2026-06-06 | 32 | 19 | 47412.75 |
| 2026-06-07 | 35 | 22 | 16830.08 |
| 2026-06-08 | 25 | 17 | 31656.00 |
| 2026-06-09 | 28 | 15 | 23539.91 |
| 2026-06-10 | 20 | 12 | 14546.10 |
| 2026-06-11 | 19 | 8 | 17007.59 |
| 2026-06-12 | 13 | 5 | 4962.02 |
| 2026-06-13 | 25 | 11 | 15929.98 |
| 2026-06-14 | 23 | 15 | 8277.52 |
| 2026-06-15 | 21 | 13 | 36280.01 |
| 2026-06-16 | 29 | 12 | 13973.45 |
| 2026-06-17 | 19 | 12 | 21696.96 |
| 2026-06-18 | 35 | 19 | 55218.16 |
| 2026-06-19 | 24 | 13 | 26076.07 |
| 2026-06-20 | 25 | 14 | 13905.55 |
| 2026-06-21 | 33 | 14 | 20887.59 |
| 2026-06-22 | 28 | 13 | 28044.65 |
| 2026-06-23 | 26 | 11 | 24019.48 |
| 2026-06-24 | 22 | 12 | 10642.12 |
| 2026-06-25 | 36 | 21 | 20257.13 |
| 2026-06-26 | 27 | 9 | 24360.46 |
| 2026-06-27 | 48 | 22 | 43175.74 |
| 2026-06-28 | 27 | 11 | 23324.31 |
| 2026-06-29 | 30 | 17 | 22917.76 |
| 2026-06-30 | 29 | 13 | 21639.68 |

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
| alert | 339 | 0.4727 | 0.4139 | 0.5251 | 994.56 |
| high | 367 | 0.6235 | 0.5254 | 0.9824 | 729.90 |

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
| retrait_distributeur | distributeur | 97 | 93546.62 |
| alimentation | en_ligne | 42 | 6728.45 |
| restauration | carte_presente | 39 | 5698.68 |
| restauration | en_ligne | 37 | 4549.17 |
| alimentation | carte_presente | 36 | 4182.66 |
| voyage | en_ligne | 34 | 90703.15 |
| vetements | carte_presente | 33 | 29963.91 |
| carburant | en_ligne | 31 | 12162.55 |
| voyage | carte_presente | 31 | 98068.36 |
| vetements | en_ligne | 27 | 16329.35 |
| carburant | carte_presente | 25 | 4001.30 |
| services | en_ligne | 22 | 7525.25 |
| sante | en_ligne | 19 | 2768.75 |
| alimentation | mobile | 18 | 5159.10 |
| restauration | mobile | 18 | 4729.27 |
| sante | carte_presente | 18 | 4102.80 |
| electronique | en_ligne | 17 | 11077.94 |
| electronique | carte_presente | 16 | 34559.08 |
| services | carte_presente | 16 | 8685.42 |
| voyage | mobile | 15 | 57713.48 |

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
| C001956 | 9 | 9 | 111.26 | 0.9157 |
| C000103 | 2 | 1 | 926.92 | 0.5889 |
| C000199 | 2 | 0 | 1391.54 | 0.4609 |
| C000510 | 2 | 1 | 1348.00 | 0.6534 |
| C000543 | 2 | 0 | 13010.12 | 0.519 |
| C000570 | 2 | 0 | 1113.13 | 0.5052 |
| C000645 | 2 | 0 | 1426.53 | 0.5014 |
| C000865 | 2 | 0 | 11231.95 | 0.495 |
| C001036 | 2 | 2 | 235.32 | 0.5543 |
| C001108 | 2 | 1 | 580.47 | 0.5647 |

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
| 706 | 747 | 2096 | 3515 | 4098 | 4548 | 19 | 308 | 295 | 84 | 0 |

## Cross-check

| Source | alerts |
|---|---:|
| Hive (`alertes_hbase`) | 706 |
| HBase `alertes` scan | 706 |
| Kafka `alertes` topic since the last reset (end offsets - start offsets) | 706 |

**EQUAL**
