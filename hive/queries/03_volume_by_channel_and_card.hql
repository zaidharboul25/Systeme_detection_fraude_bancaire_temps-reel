-- Breaks down payment activity across acquisition channel (canal) and card type (type_carte).
-- Surfaces remote exposure (en_ligne, mobile) versus physical terminal / ATM operations.
USE fraud_dw;

SELECT
    canal,
    type_carte,
    COUNT(*) AS tx_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS pct_tx,
    ROUND(SUM(montant), 2) AS total_montant,
    ROUND(AVG(montant), 2) AS avg_montant
FROM silver_transactions
GROUP BY canal, type_carte
ORDER BY canal, tx_count DESC;
