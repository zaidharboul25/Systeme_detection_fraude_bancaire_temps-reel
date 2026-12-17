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
