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
