-- Distribution of the stored latency_ms (t1 - t0) of the alerts
SELECT count(*) AS alerts, min(latency_ms) AS min_ms,
       CAST(percentile(latency_ms, 0.5) AS BIGINT) AS p50_ms, CAST(percentile(latency_ms, 0.95) AS BIGINT) AS p95_ms,
       CAST(percentile(latency_ms, 0.99) AS BIGINT) AS p99_ms, max(latency_ms) AS max_ms,
       sum(CASE WHEN latency_ms <  1000 THEN 1 ELSE 0 END) AS lt_1s,
       sum(CASE WHEN latency_ms >= 1000 AND latency_ms < 2000 THEN 1 ELSE 0 END) AS s1_2,
       sum(CASE WHEN latency_ms >= 2000 AND latency_ms < 3000 THEN 1 ELSE 0 END) AS s2_3,
       sum(CASE WHEN latency_ms >= 3000 AND latency_ms < 5000 THEN 1 ELSE 0 END) AS s3_5,
       sum(CASE WHEN latency_ms >= 5000 THEN 1 ELSE 0 END) AS ge_5s
FROM fraud_dw.alertes_v;
