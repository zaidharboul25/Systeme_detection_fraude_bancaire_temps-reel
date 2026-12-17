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
