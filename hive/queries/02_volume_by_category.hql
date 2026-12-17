-- Ranks merchant spending categories by transaction volume and total monetary value.
-- Highlights high-ticket categories (e.g. voyage, electronique, jeux_en_ligne) vs everyday retail.
USE fraud_dw;

SELECT
    categorie,
    COUNT(*) AS tx_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_volume,
    ROUND(SUM(montant), 2) AS total_montant,
    ROUND(AVG(montant), 2) AS avg_montant,
    ROUND(MAX(montant), 2) AS max_montant
FROM silver_transactions
GROUP BY categorie
ORDER BY total_montant DESC;
