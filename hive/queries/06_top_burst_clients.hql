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
