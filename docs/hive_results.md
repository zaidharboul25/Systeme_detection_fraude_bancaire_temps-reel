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
| 2026-01-01  | 236       | 81496.18       | 345.32       |
| 2026-01-02  | 299       | 89927.55       | 300.76       |
| 2026-01-03  | 291       | 128154.67      | 440.39       |
| 2026-01-04  | 318       | 133845.44      | 420.9        |
| 2026-01-05  | 252       | 109251.56      | 433.54       |
| 2026-01-06  | 251       | 98853.73       | 393.84       |
| 2026-01-07  | 245       | 74203.55       | 302.87       |
| 2026-01-08  | 259       | 107436.77      | 414.81       |
| 2026-01-09  | 238       | 110284.11      | 463.38       |
| 2026-01-10  | 306       | 123853.85      | 404.75       |
| 2026-01-11  | 310       | 132389.46      | 427.06       |
| 2026-01-12  | 212       | 80662.96       | 380.49       |
| 2026-01-13  | 255       | 106324.01      | 416.96       |
| 2026-01-14  | 228       | 76738.06       | 336.57       |
| 2026-01-15  | 265       | 89533.43       | 337.86       |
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
+-----------------------+-----------+-------------+----------------+--------------+--------------+
|       categorie       | tx_count  | pct_volume  | total_montant  | avg_montant  | max_montant  |
+-----------------------+-----------+-------------+----------------+--------------+--------------+
| electronique          | 4402      | 8.80        | 8327572.49     | 1891.77      | 18000.0      |
| voyage                | 975       | 1.95        | 2431787.31     | 2494.14      | 30000.0      |
| retrait_distributeur  | 4617      | 9.23        | 1859263.05     | 402.7        | 5841.59      |
| restauration          | 9621      | 19.24       | 1443192.08     | 150.0        | 7945.58      |
| vetements             | 5250      | 10.50       | 1441912.95     | 274.65       | 6278.26      |
| services              | 5247      | 10.49       | 1288320.27     | 245.53       | 5880.81      |
| alimentation          | 8826      | 17.65       | 1004868.07     | 113.85       | 4981.88      |
| carburant             | 5518      | 11.04       | 763683.2       | 138.4        | 8268.23      |
| sante                 | 4312      | 8.62        | 755560.08      | 175.22       | 5842.39      |
| jeux_en_ligne         | 1232      | 2.46        | 159470.8       | 129.44       | 3159.19      |
+-----------------------+-----------+-------------+----------------+--------------+--------------+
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
+-----------------+-------------+-----------+---------+----------------+--------------+
|      canal      | type_carte  | tx_count  | pct_tx  | total_montant  | avg_montant  |
+-----------------+-------------+-----------+---------+----------------+--------------+
| carte_presente  | debit       | 13684     | 27.37   | 5171556.9      | 377.93       |
| carte_presente  | credit      | 4532      | 9.06    | 1830835.9      | 403.98       |
| carte_presente  | prepayee    | 1150      | 2.30    | 463785.73      | 403.29       |
| distributeur    | debit       | 5907      | 11.81   | 2385162.68     | 403.79       |
| distributeur    | credit      | 1978      | 3.96    | 820278.85      | 414.7        |
| distributeur    | prepayee    | 516       | 1.03    | 202578.77      | 392.59       |
| en_ligne        | debit       | 9193      | 18.39   | 3455241.8      | 375.86       |
| en_ligne        | credit      | 3219      | 6.44    | 1208559.45     | 375.45       |
| en_ligne        | prepayee    | 798       | 1.60    | 361523.24      | 453.04       |
| mobile          | debit       | 6349      | 12.70   | 2455194.64     | 386.71       |
| mobile          | credit      | 2152      | 4.30    | 920444.82      | 427.72       |
| mobile          | prepayee    | 522       | 1.04    | 200467.52      | 384.04       |
+-----------------+-------------+-----------+---------+----------------+--------------+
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
| en_ligne        | 13210     | 579       | 4.38          | 350.45             |
| distributeur    | 8401      | 291       | 3.46          | 473.32             |
| carte_presente  | 19366     | 650       | 3.36          | 455.26             |
| mobile          | 9023      | 290       | 3.21          | 411.58             |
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
+-------+-----------+-----------+-------------+----------------+--------------+
| pays  | geo_zone  | tx_count  | pct_volume  | total_montant  | avg_montant  |
+-------+-----------+-----------+-------------+----------------+--------------+
| MA    | DOMESTIC  | 46251     | 92.50       | 1.811912752E7  | 391.76       |
| FR    | FOREIGN   | 1337      | 2.67        | 470318.5       | 351.77       |
| ES    | FOREIGN   | 880       | 1.76        | 281235.95      | 319.59       |
| TR    | FOREIGN   | 620       | 1.24        | 251030.39      | 404.89       |
| AE    | FOREIGN   | 609       | 1.22        | 220100.54      | 361.41       |
| US    | FOREIGN   | 303       | 0.61        | 133817.4       | 441.64       |
+-------+-----------+-----------+-------------+----------------+--------------+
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
+------------+-----------------+---------------+-----------------+---------------------+----------------------+--------------------+
| id_client  | segment_client  | ville_client  | burst_tx_count  | peak_tx_per_minute  | burst_total_montant  | burst_avg_montant  |
+------------+-----------------+---------------+-----------------+---------------------+----------------------+--------------------+
| C001485    | senior          | Marrakech     | 10              | 4                   | 144.09               | 14.41              |
| C000336    | jeune           | Marrakech     | 10              | 4                   | 139.73               | 13.97              |
| C000896    | jeune           | Agadir        | 10              | 4                   | 133.13               | 13.31              |
| C002069    | standard        | Casablanca    | 10              | 4                   | 123.9                | 12.39              |
| C004051    | standard        | Tétouan       | 10              | 4                   | 121.1                | 12.11              |
| C003920    | jeune           | Tanger        | 10              | 4                   | 109.91               | 10.99              |
| C000677    | standard        | Tétouan       | 10              | 4                   | 85.19                | 8.52               |
| C002408    | standard        | Casablanca    | 8               | 4                   | 138.8                | 17.35              |
| C004961    | standard        | Casablanca    | 8               | 4                   | 128.28               | 16.04              |
| C002043    | standard        | Marrakech     | 8               | 4                   | 112.41               | 14.05              |
| C001956    | standard        | Oujda         | 8               | 4                   | 106.6                | 13.33              |
| C002346    | standard        | Casablanca    | 8               | 4                   | 92.27                | 11.53              |
| C001021    | senior          | Agadir        | 8               | 4                   | 73.76                | 9.22               |
| C002206    | standard        | Rabat         | 7               | 4                   | 78.13                | 11.16              |
| C004050    | standard        | Marrakech     | 7               | 4                   | 55.62                | 7.95               |
+------------+-----------------+---------------+-----------------+---------------------+----------------------+--------------------+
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
| standard        | 29006     | 1964          | 6.77           | 349.84            | 363.57            |
| premium         | 8389      | 541           | 6.45           | 673.11            | 622.93            |
| jeune           | 7670      | 525           | 6.84           | 272.84            | 307.7             |
| senior          | 4935      | 336           | 6.81           | 316.55            | 341.45            |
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
| bad_amount     | 100            | 33.33           |
| missing_field  | 100            | 33.33           |
| bad_ts         | 50             | 16.67           |
| truncated      | 50             | 16.67           |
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
| premium         | 8389      | 262.69       | 2637.43      | 8442.92      | 702                    |
| standard        | 29006     | 133.09       | 1386.7       | 4035.2       | 1329                   |
| senior          | 4935      | 121.6        | 1332.72      | 3682.42      | 213                    |
| jeune           | 7670      | 99.99        | 1065.67      | 3261.01      | 268                    |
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
+---------------------------------------+------------+----------------------+----------+--------------------+------------------------+-------------------+---------------------------+-------------------------+-------+-----------+
|            id_transaction             | id_client  |          ts          | montant  | avg_amount_prev_5  | amount_to_prev5_ratio  | tx_count_prev_1h  | distinct_cities_prev_24h  | time_since_prev_tx_sec  | pays  |   canal   |
+---------------------------------------+------------+----------------------+----------+--------------------+------------------------+-------------------+---------------------------+-------------------------+-------+-----------+
| 00000000-0000-0000-0eaa-67def1e365ba  | C001021    | 2026-04-04 20:31:41  | 22.72    | 7.052              | 3.2218                 | 6                 | 5                         | 17                      | MA    | en_ligne  |
| 00000000-0000-0000-0146-0a397c91f494  | C004050    | 2026-01-30 13:29:30  | 17.47    | 5.765              | 3.0304                 | 2                 | 1                         | 17                      | MA    | en_ligne  |
| 00000000-0000-0000-2c1c-b92f6d3cb451  | C002069    | 2026-01-15 15:37:31  | 24.77    | 8.18               | 3.0281                 | 5                 | 3                         | 17                      | ES    | en_ligne  |
| 00000000-0000-0000-2d81-1e48b72f4fab  | C003920    | 2026-03-31 08:18:02  | 20.95    | 7.878              | 2.6593                 | 8                 | 4                         | 16                      | MA    | en_ligne  |
| 00000000-0000-0000-3b23-d99b98a7f66c  | C001021    | 2026-04-04 20:32:14  | 22.06    | 8.9                | 2.4787                 | 8                 | 6                         | 17                      | MA    | en_ligne  |
| 00000000-0000-0000-1285-a640e637835b  | C002206    | 2026-01-30 16:12:45  | 21.39    | 8.65               | 2.4728                 | 7                 | 7                         | 16                      | MA    | en_ligne  |
| 00000000-0000-0000-6b9e-d54405d8aab1  | C000677    | 2026-01-24 13:16:32  | 16.02    | 6.728              | 2.3811                 | 5                 | 3                         | 17                      | MA    | en_ligne  |
| 00000000-0000-0000-0c21-22e78a99a5c3  | C000896    | 2026-05-26 09:25:46  | 23.86    | 10.424             | 2.2889                 | 5                 | 5                         | 17                      | MA    | en_ligne  |
| 00000000-0000-0000-2d3b-f5c21d76fce4  | C001956    | 2026-06-07 15:27:41  | 24.73    | 11.108             | 2.2263                 | 7                 | 4                         | 16                      | MA    | en_ligne  |
| 00000000-0000-0000-005a-1faae6e7c289  | C002043    | 2026-05-29 09:51:32  | 23.58    | 11.27              | 2.0923                 | 9                 | 7                         | 17                      | MA    | en_ligne  |
| 00000000-0000-0000-34fa-6f296e39e4d4  | C000896    | 2026-05-26 09:26:36  | 23.55    | 11.376             | 2.0701                 | 8                 | 6                         | 17                      | MA    | en_ligne  |
+---------------------------------------+------------+----------------------+----------+--------------------+------------------------+-------------------+---------------------------+-------------------------+-------+-----------+
```
