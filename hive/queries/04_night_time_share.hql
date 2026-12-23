-- Computes the share of night-time transactions (22:00 to 05:59) overall and per payment channel.
-- Elevated nocturnal activity on remote channels (en_ligne, mobile) is a key behavioural risk indicator.
USE fraud_dw;

SELECT
    canal,
    COUNT(*) AS total_tx,
    SUM(CASE WHEN (HOUR(CAST(ts AS TIMESTAMP)) >= 22 OR HOUR(CAST(ts AS TIMESTAMP)) < 6) THEN 1 ELSE 0 END) AS night_tx,
    ROUND(
        SUM(CASE WHEN (HOUR(CAST(ts AS TIMESTAMP)) >= 22 OR HOUR(CAST(ts AS TIMESTAMP)) < 6) THEN 1 ELSE 0 END) * 100.0 / COUNT(*),
        2
    ) AS night_tx_pct,
    ROUND(
        AVG(CASE WHEN (HOUR(CAST(ts AS TIMESTAMP)) >= 22 OR HOUR(CAST(ts AS TIMESTAMP)) < 6) THEN montant END),
        2
    ) AS night_avg_montant
FROM silver_transactions
GROUP BY canal
ORDER BY night_tx_pct DESC;
