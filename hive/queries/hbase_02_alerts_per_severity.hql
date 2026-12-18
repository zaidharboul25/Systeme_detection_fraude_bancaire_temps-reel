-- Alerts per severity
SELECT severity, count(*) AS alerts, round(avg(proba), 4) AS avg_proba, round(min(proba), 4) AS min_proba,
       round(max(proba), 4) AS max_proba, CAST(avg(montant_mad) AS DECIMAL(12, 2)) AS avg_mad
FROM fraud_dw.alertes_v
GROUP BY severity
ORDER BY severity;
