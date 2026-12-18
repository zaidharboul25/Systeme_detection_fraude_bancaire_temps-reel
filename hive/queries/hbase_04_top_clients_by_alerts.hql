-- Top 10 clients by number of alerts
SELECT id_client, count(*) AS alerts, sum(CASE WHEN severity = 'high' THEN 1 ELSE 0 END) AS high_alerts,
       CAST(sum(montant_mad) AS DECIMAL(14, 2)) AS total_mad, round(max(proba), 4) AS max_proba
FROM fraud_dw.alertes_v
GROUP BY id_client
ORDER BY alerts DESC, id_client
LIMIT 10;
