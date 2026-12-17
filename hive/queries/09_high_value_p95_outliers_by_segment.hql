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
