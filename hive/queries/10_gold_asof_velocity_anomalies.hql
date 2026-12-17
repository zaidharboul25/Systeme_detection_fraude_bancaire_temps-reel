-- Queries Gold AS-OF client features to surface rapid multi-city spikes with large spend jumps over trailing 5-tx mean.
-- Demonstrates strictly past behavioural anomaly signals (distinct_cities_prev_24h, amount_to_prev5_ratio, tx_count_prev_1h).
USE fraud_dw;

SELECT
    id_transaction,
    id_client,
    ts,
    montant,
    avg_amount_prev_5,
    amount_to_prev5_ratio,
    tx_count_prev_1h,
    distinct_cities_prev_24h,
    time_since_prev_tx_sec,
    pays,
    canal
FROM gold_client_features
WHERE prior_tx_count >= 2
  AND tx_count_prev_1h >= 2
  AND amount_to_prev5_ratio >= 2.0
ORDER BY amount_to_prev5_ratio DESC
LIMIT 15;
