-- Alerts per payload day (amounts in MAD)
SELECT day, count(*) AS alerts, sum(CASE WHEN severity = 'high' THEN 1 ELSE 0 END) AS high_alerts,
       CAST(sum(montant_mad) AS DECIMAL(14, 2)) AS total_mad
FROM fraud_dw.alertes_v
GROUP BY day
ORDER BY day;
