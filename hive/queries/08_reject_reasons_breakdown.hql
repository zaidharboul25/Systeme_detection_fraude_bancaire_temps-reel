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
