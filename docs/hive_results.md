# Hive Analytical Query Results (`Step 3.4` & `3.5`)

Executed via Beeline (`jdbc:hive2://localhost:10000`) against external partitioned tables in `fraud_dw` (`silver_transactions`, `silver_rejects`, `gold_daily_kpis`, `gold_client_features`).

## `01_daily_volume_and_amount.hql`

> Shows daily transaction volume, total spend, and average ticket size from Silver (first 15 days + summary).
> Used alongside MapReduce and Pig daily totals to verify exact 3-way reconciliation across all 181 days.

```sql
-- Shows daily transaction volume, total spend, and average ticket size from Silver (first 15 days + summary).
-- Used alongside MapReduce and Pig daily totals to verify exact 3-way reconciliation across all 181 days.
USE fraud_dw;

SELECT
    day,
    COUNT(*) AS tx_count,
    ROUND(SUM(montant), 2) AS total_montant,
    ROUND(AVG(montant), 2) AS avg_montant
FROM silver_transactions
GROUP BY day
ORDER BY day
LIMIT 15;
```

**Result:**
```text
+-------------+-----------+----------------+--------------+
|     day     | tx_count  | total_montant  | avg_montant  |
+-------------+-----------+----------------+--------------+
| 2024-09-20  | 2414      | 156487.09      | 64.82        |
| 2024-09-21  | 1118      | 70723.58       | 63.26        |
| 2024-09-22  | 1236      | 86516.49       | 70.0         |
| 2024-09-23  | 1474      | 112436.39      | 76.28        |
| 2024-09-24  | 1409      | 97496.13       | 69.2         |
| 2024-09-25  | 2029      | 135816.21      | 66.94        |
| 2024-09-26  | 2425      | 178233.18      | 73.5         |
| 2024-09-27  | 2314      | 168061.93      | 72.63        |
| 2024-09-28  | 1158      | 88906.06       | 76.78        |
| 2024-09-29  | 1249      | 87716.01       | 70.23        |
| 2024-09-30  | 1439      | 108301.6       | 75.26        |
| 2024-10-01  | 1456      | 103636.58      | 71.18        |
| 2024-10-02  | 1980      | 150087.55      | 75.8         |
| 2024-10-03  | 2443      | 173760.76      | 71.13        |
| 2024-10-04  | 2360      | 181937.15      | 77.09        |
+-------------+-----------+----------------+--------------+
```

## `02_volume_by_category.hql`

> Ranks merchant spending categories by transaction volume and total monetary value.
> Highlights high-ticket categories (e.g. voyage, electronique, jeux_en_ligne) vs everyday retail.

```sql
-- Ranks merchant spending categories by transaction volume and total monetary value.
-- Highlights high-ticket categories (e.g. voyage, electronique, jeux_en_ligne) vs everyday retail.
USE fraud_dw;

SELECT
    categorie,
    COUNT(*) AS tx_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_volume,
    ROUND(SUM(montant), 2) AS total_montant,
    ROUND(AVG(montant), 2) AS avg_montant,
    ROUND(MAX(montant), 2) AS max_montant
FROM silver_transactions
GROUP BY categorie
ORDER BY total_montant DESC;
```

**Result:**
```text
+-----------------+-----------+-------------+----------------+--------------+--------------+
|    categorie    | tx_count  | pct_volume  | total_montant  | avg_montant  | max_montant  |
+-----------------+-----------+-------------+----------------+--------------+--------------+
| grocery_pos     | 176191    | 9.51        | 2.055094397E7  | 116.64       | 397.97       |
| shopping_pos    | 166463    | 8.99        | 1.313505222E7  | 78.91        | 9754.72      |
| shopping_net    | 139322    | 7.52        | 1.211292967E7  | 86.94        | 9555.26      |
| gas_transport   | 188029    | 10.15       | 1.193556785E7  | 63.48        | 154.03       |
| home            | 175460    | 9.47        | 1.0209698E7    | 58.19        | 560.81       |
| kids_pets       | 161727    | 8.73        | 9303806.75     | 57.53        | 586.34       |
| entertainment   | 134118    | 7.24        | 8602726.58     | 64.14        | 934.47       |
| misc_net        | 90654     | 4.89        | 7268761.94     | 80.18        | 4084.34      |
| misc_pos        | 114229    | 6.17        | 7159471.47     | 62.68        | 4800.65      |
| food_dining     | 130729    | 7.06        | 6666407.52     | 50.99        | 769.26       |
| health_fitness  | 122553    | 6.62        | 6628642.21     | 54.09        | 598.38       |
| travel          | 57956     | 3.13        | 6477809.25     | 111.77       | 28948.9      |
| personal_care   | 130085    | 7.02        | 6250310.53     | 48.05        | 527.03       |
| grocery_net     | 64878     | 3.50        | 3483204.05     | 53.69        | 185.81       |
+-----------------+-----------+-------------+----------------+--------------+--------------+
```

## `03_volume_by_channel_and_card.hql`

> Breaks down payment activity across acquisition channel (canal) and card type (type_carte).
> Surfaces remote exposure (en_ligne, mobile) versus physical terminal / ATM operations.

```sql
-- Breaks down payment activity across acquisition channel (canal) and card type (type_carte).
-- Surfaces remote exposure (en_ligne, mobile) versus physical terminal / ATM operations.
USE fraud_dw;

SELECT
    canal,
    type_carte,
    COUNT(*) AS tx_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_tx,
    ROUND(SUM(montant), 2) AS total_montant,
    ROUND(AVG(montant), 2) AS avg_montant
FROM silver_transactions
GROUP BY canal, type_carte
ORDER BY canal, tx_count DESC;
```

**Result:**
```text
+-----------------+-------------+-----------+---------+-----------------+--------------+
|      canal      | type_carte  | tx_count  | pct_tx  |  total_montant  | avg_montant  |
+-----------------+-------------+-----------+---------+-----------------+--------------+
| carte_presente  | credit      | 1557540   | 84.08   | 1.0692043635E8  | 68.65        |
| en_ligne        | credit      | 294854    | 15.92   | 2.286489566E7   | 77.55        |
+-----------------+-------------+-----------+---------+-----------------+--------------+
```

## `04_night_time_share.hql`

> Computes the share of night-time transactions (00:00 to 05:59) overall and per payment channel.
> Elevated nocturnal activity on remote channels (en_ligne, mobile) is a key behavioural risk indicator.

```sql
-- Computes the share of night-time transactions (00:00 to 05:59) overall and per payment channel.
-- Elevated nocturnal activity on remote channels (en_ligne, mobile) is a key behavioural risk indicator.
USE fraud_dw;

SELECT
    canal,
    COUNT(*) AS total_tx,
    SUM(CASE WHEN HOUR(CAST(ts AS TIMESTAMP)) BETWEEN 0 AND 5 THEN 1 ELSE 0 END) AS night_tx,
    ROUND(
        SUM(CASE WHEN HOUR(CAST(ts AS TIMESTAMP)) BETWEEN 0 AND 5 THEN 1 ELSE 0 END) * 100.0 / COUNT(*),
        2
    ) AS night_tx_pct,
    ROUND(
        AVG(CASE WHEN HOUR(CAST(ts AS TIMESTAMP)) BETWEEN 0 AND 5 THEN montant END),
        2
    ) AS night_avg_montant
FROM silver_transactions
GROUP BY canal
ORDER BY night_tx_pct DESC;
```

**Result:**
```text
+-----------------+-----------+-----------+---------------+--------------------+
|      canal      | total_tx  | night_tx  | night_tx_pct  | night_avg_montant  |
+-----------------+-----------+-----------+---------------+--------------------+
| en_ligne        | 294854    | 99214     | 33.65         | 68.4               |
| carte_presente  | 1557540   | 264561    | 16.99         | 81.81              |
+-----------------+-----------+-----------+---------------+--------------------+
```

## `05_foreign_country_share.hql`

> Measures domestic (MA) versus cross-border (FR, ES, US, AE, TR) transaction share and ticket size.
> Quantifies international exposure where average amounts and card-not-present risk diverge sharply.

```sql
-- Measures domestic (MA) versus cross-border (FR, ES, US, AE, TR) transaction share and ticket size.
-- Quantifies international exposure where average amounts and card-not-present risk diverge sharply.
USE fraud_dw;

SELECT
    pays,
    CASE WHEN pays = 'MA' THEN 'DOMESTIC' ELSE 'FOREIGN' END AS geo_zone,
    COUNT(*) AS tx_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_volume,
    ROUND(SUM(montant), 2) AS total_montant,
    ROUND(AVG(montant), 2) AS avg_montant
FROM silver_transactions
GROUP BY pays
ORDER BY tx_count DESC;
```

**Result:**
```text
+-------+-----------+-----------+-------------+-----------------+--------------+
| pays  | geo_zone  | tx_count  | pct_volume  |  total_montant  | avg_montant  |
+-------+-----------+-----------+-------------+-----------------+--------------+
| US    | FOREIGN   | 1852394   | 100.00      | 1.2978533201E8  | 70.06        |
+-------+-----------+-----------+-------------+-----------------+--------------+
```

## `06_top_burst_clients.hql`

> Identifies top clients triggering Pig's per-minute burst detector (is_burst = 1, > N tx/minute).
> Reports burst transaction count, peak transactions within a single minute, and total burst spend.

```sql
-- Identifies top clients triggering Pig's per-minute burst detector (is_burst = 1, > N tx/minute).
-- Reports burst transaction count, peak transactions within a single minute, and total burst spend.
USE fraud_dw;

SELECT
    id_client,
    segment_client,
    ville_client,
    COUNT(*) AS burst_tx_count,
    MAX(tx_in_minute) AS peak_tx_per_minute,
    ROUND(SUM(montant), 2) AS burst_total_montant,
    ROUND(AVG(montant), 2) AS burst_avg_montant
FROM silver_transactions
WHERE is_burst = 1
GROUP BY id_client, segment_client, ville_client
ORDER BY burst_tx_count DESC, burst_total_montant DESC
LIMIT 15;
```

**Result:**
```text
+------------+-----------------+----------------+-----------------+---------------------+----------------------+--------------------+
| id_client  | segment_client  |  ville_client  | burst_tx_count  | peak_tx_per_minute  | burst_total_montant  | burst_avg_montant  |
+------------+-----------------+----------------+-----------------+---------------------+----------------------+--------------------+
| C000035    | standard        | Spring Church  | 3               | 3                   | 273.61               | 91.2               |
| C000463    | standard        | Bowdoin        | 3               | 3                   | 85.07                | 28.36              |
| C000504    | standard        | Falmouth       | 3               | 3                   | 72.36                | 24.12              |
| C000704    | standard        | Reno           | 3               | 3                   | 63.18                | 21.06              |
+------------+-----------------+----------------+-----------------+---------------------+----------------------+--------------------+
```

## `07_away_from_home_city_rate.hql`

> Compares home-city transactions against out-of-city operations (ville <> ville_client) by client segment.
> Validates geographic displacement signals across standard, premium, and jeune client populations.

```sql
-- Compares home-city transactions against out-of-city operations (ville <> ville_client) by client segment.
-- Validates geographic displacement signals across standard, premium, and jeune client populations.
USE fraud_dw;

SELECT
    segment_client,
    COUNT(*) AS total_tx,
    SUM(CASE WHEN ville <> ville_client THEN 1 ELSE 0 END) AS away_city_tx,
    ROUND(SUM(CASE WHEN ville <> ville_client THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS away_city_pct,
    ROUND(AVG(CASE WHEN ville = ville_client THEN montant END), 2) AS home_avg_montant,
    ROUND(AVG(CASE WHEN ville <> ville_client THEN montant END), 2) AS away_avg_montant
FROM silver_transactions
GROUP BY segment_client
ORDER BY total_tx DESC;
```

**Result:**
```text
+-----------------+-----------+---------------+----------------+-------------------+-------------------+
| segment_client  | total_tx  | away_city_tx  | away_city_pct  | home_avg_montant  | away_avg_montant  |
+-----------------+-----------+---------------+----------------+-------------------+-------------------+
| standard        | 1852394   | 1457923       | 78.70          | 70.1              | 70.05             |
+-----------------+-----------+---------------+----------------+-------------------+-------------------+
```

## `08_reject_reasons_breakdown.hql`

> Audits all malformed or invalid Bronze lines quarantined into /datalake/silver/rejects by Pig.
> Reconciles exact counts per reject_reason (truncated, missing_field, bad_ts, bad_amount).

```sql
-- Audits all malformed or invalid Bronze lines quarantined into /datalake/silver/rejects by Pig.
-- Reconciles exact counts per reject_reason (truncated, missing_field, bad_ts, bad_amount).
USE fraud_dw;

SELECT
    reject_reason,
    COUNT(*) AS rejected_rows,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_of_rejects
FROM silver_rejects
GROUP BY reject_reason
ORDER BY rejected_rows DESC, reject_reason ASC;
```

**Result:**
```text
+----------------+----------------+-----------------+
| reject_reason  | rejected_rows  | pct_of_rejects  |
+----------------+----------------+-----------------+
+----------------+----------------+-----------------+
```

## `09_high_value_p95_outliers_by_segment.hql`

> Profiles spend percentiles (p50, p95, p99) and high-value transactions (montant >= 1500) per client segment.
> Establishes segment-level monetary baselines for anomaly thresholds without touching fraud labels.

```sql
-- Profiles spend percentiles (p50, p95, p99) and high-value transactions (montant >= 1500) per client segment.
-- Establishes segment-level monetary baselines for anomaly thresholds without touching fraud labels.
USE fraud_dw;

SELECT
    segment_client,
    COUNT(*) AS tx_count,
    ROUND(PERCENTILE_APPROX(montant, 0.50), 2) AS p50_montant,
    ROUND(PERCENTILE_APPROX(montant, 0.95), 2) AS p95_montant,
    ROUND(PERCENTILE_APPROX(montant, 0.99), 2) AS p99_montant,
    SUM(CASE WHEN montant >= 1500.0 THEN 1 ELSE 0 END) AS high_value_tx_ge_1500
FROM silver_transactions
GROUP BY segment_client
ORDER BY p99_montant DESC;
```

**Result:**
```text
+-----------------+-----------+--------------+--------------+--------------+------------------------+
| segment_client  | tx_count  | p50_montant  | p95_montant  | p99_montant  | high_value_tx_ge_1500  |
+-----------------+-----------+--------------+--------------+--------------+------------------------+
| standard        | 1852394   | 47.38        | 195.27       | 537.85       | 1903                   |
+-----------------+-----------+--------------+--------------+--------------+------------------------+
```

## `10_gold_asof_velocity_anomalies.hql`

> Queries Gold AS-OF client features to surface rapid multi-city spikes with large spend jumps over trailing 5-tx mean.
> Demonstrates strictly past behavioural anomaly signals (distinct_cities_prev_24h, amount_to_prev5_ratio, tx_count_prev_1h).

```sql
-- Queries Gold AS-OF client features to surface rapid multi-city spikes with large spend jumps over trailing 5-tx mean.
-- Demonstrates strictly past behavioural anomaly signals (distinct_cities_prev_24h, amount_to_prev5_ratio, tx_count_prev_1h).
USE fraud_dw;

SELECT
    id_transaction,
    id_client,
    ts,
    montant,
    avg_amount_prev_5,
    amount_to_prev5_ratio,
    tx_count_prev_1h,
    distinct_cities_prev_24h,
    time_since_prev_tx_sec,
    pays,
    canal
FROM gold_client_features
WHERE prior_tx_count >= 2
  AND tx_count_prev_1h >= 2
  AND amount_to_prev5_ratio >= 2.0
ORDER BY amount_to_prev5_ratio DESC
LIMIT 15;
```

**Result:**
```text
+-----------------------------------+------------+----------------------+----------+--------------------+------------------------+-------------------+---------------------------+-------------------------+-------+-----------------+
|          id_transaction           | id_client  |          ts          | montant  | avg_amount_prev_5  | amount_to_prev5_ratio  | tx_count_prev_1h  | distinct_cities_prev_24h  | time_since_prev_tx_sec  | pays  |      canal      |
+-----------------------------------+------------+----------------------+----------+--------------------+------------------------+-------------------+---------------------------+-------------------------+-------+-----------------+
| b224918a3143d05371873319d3d8c989  | C000425    | 2025-05-08 21:10:16  | 5969.63  | 16.146             | 369.7281               | 3                 | 2                         | 1460                    | US    | carte_presente  |
| 1a1eb043b51210525312cb4739894a77  | C000562    | 2026-09-10 22:32:23  | 1799.39  | 5.184              | 347.1046               | 2                 | 4                         | 3                       | US    | en_ligne        |
| 89a6d87ef8c12f723d71fe43082fde1d  | C000562    | 2025-11-12 19:09:00  | 3855.61  | 15.182             | 253.9593               | 2                 | 4                         | 1128                    | US    | carte_presente  |
| 8b022fa387bc2c7bc64e4bc454716358  | C000354    | 2025-04-21 16:58:24  | 4430.83  | 23.828             | 185.9506               | 2                 | 2                         | 90                      | US    | carte_presente  |
| 3cb3a3db6c72589999889751f1201b5d  | C000338    | 2026-03-06 17:57:00  | 4246.28  | 22.914             | 185.3138               | 3                 | 7                         | 320                     | US    | carte_presente  |
| a1328a9dff4558556d5b8987810fde74  | C000636    | 2025-02-12 17:13:14  | 4262.78  | 26.576             | 160.3996               | 2                 | 4                         | 2338                    | US    | en_ligne        |
| c4f69f00b7f8544be7fbe585fa1bbbe6  | C000103    | 2026-06-29 11:56:01  | 1377.36  | 8.628              | 159.6384               | 2                 | 4                         | 181                     | US    | en_ligne        |
| 73cafabef69a74d5128fa65a89a0e71a  | C000431    | 2026-03-06 14:57:55  | 1464.17  | 9.19               | 159.3221               | 2                 | 7                         | 2272                    | US    | en_ligne        |
| e0406c669e8d2f328bc7e36810da9c9c  | C000117    | 2025-08-31 20:35:42  | 5695.02  | 36.55              | 155.8145               | 2                 | 2                         | 2459                    | US    | carte_presente  |
| ecd9ccd71b6f7ba890588cac687e02fc  | C000356    | 2026-08-27 15:56:14  | 1128.62  | 7.874              | 143.335                | 2                 | 14                        | 777                     | US    | carte_presente  |
| 9960bc4b6c34ea63eba4209772e1b27b  | C000748    | 2026-09-07 12:32:56  | 2899.68  | 20.706             | 140.0406               | 2                 | 2                         | 41                      | US    | en_ligne        |
| 14c1b6772fe72e0a26b41f9f79cbe77f  | C000383    | 2026-08-27 18:21:01  | 4120.28  | 29.88              | 137.8942               | 3                 | 12                        | 834                     | US    | en_ligne        |
| 9a85be7b2c09a9b09dd59c4a156110f0  | C000431    | 2026-01-15 14:00:09  | 2492.04  | 19.28              | 129.2552               | 3                 | 3                         | 1282                    | US    | carte_presente  |
| 0af2512fb0d5f486f7c2687416c5f81a  | C000021    | 2025-03-20 19:50:14  | 1191.01  | 9.52               | 125.1061               | 2                 | 3                         | 1250                    | US    | en_ligne        |
| 7e86d12a74425015d97b387c918e1c43  | C000008    | 2025-09-16 23:16:53  | 5386.67  | 44.818             | 120.1899               | 2                 | 4                         | 172                     | US    | carte_presente  |
+-----------------------------------+------------+----------------------+----------+--------------------+------------------------+-------------------+---------------------------+-------------------------+-------+-----------------+
```
