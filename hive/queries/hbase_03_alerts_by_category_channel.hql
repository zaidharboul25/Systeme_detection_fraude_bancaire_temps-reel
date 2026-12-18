-- Alerts per merchant category and channel
SELECT categorie, canal, count(*) AS alerts, CAST(sum(montant_mad) AS DECIMAL(14, 2)) AS total_mad
FROM fraud_dw.alertes_v
GROUP BY categorie, canal
ORDER BY alerts DESC, categorie, canal
LIMIT 20;
