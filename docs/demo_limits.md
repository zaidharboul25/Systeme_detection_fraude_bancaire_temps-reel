# Demo limits (Step 5c, item 3)

Measured on the 7,552-row test period (06-04..06-30), clean source, state reset (cutoff 2026-06-03) before each rate, supervised scorer (`scripts/run_scorer.sh`, `local[2]`, trigger 1 s). `t1 - t0` = HBase `score:scored_at_ms` minus the Kafka record timestamp. One run per rate. Reproduce: `bash streaming/knee_run.sh <rate>`.

| Rate (msg/s) | Duration | Scored rows t1-t0 median / p95 / max (ms) | Alerts t1-t0 median / p95 / max (ms) | Mean batch (ms) | Batches |
|---:|---:|---|---|---:|---:|
| 25 | 302 s | 1746 / 2799 / 5270 | 1746 / 2726 / 4550 | 1176 | 227 |
| 50 | 151 s | 1492 / 2357 / 3928 | 1476 / 2306 / 3888 | 1060 | 131 |
| 100 | 76 s | 1481 / 2590 / 3948 | 1438 / 2470 / 3928 | 1010 | 64 |
| 150 | 50 s | 1528 / **4109** / 5254 | 1506 / **4112** / 5220 | 1330 | 41 |

(Mean batch = mean of `batch_ms` over the run; the median/p95/max of `batch_ms` are in the run logs: 150 msg/s has p95 2748 ms and max 3594 ms, i.e. batches no longer fit the 1 s trigger and rows queue.)

## Max demo rate: **100 msg/s**

It is the highest tested rate with p95 < 3000 ms (2590 ms scored rows, 2470 ms alerts). The margin is about 400 ms, and 150 msg/s breaks it, so the knee lies between 100 and 150 msg/s. The demo uses 100 msg/s as the ceiling; below it, p95 stays between 2.3 and 2.8 s.

## Notes

- The 25 msg/s point is not faster than 50 or 100: the cost per batch is mostly fixed (Kafka read plus dedupe state about 430-670 ms, model about 250 ms, Parquet about 220 ms), so small batches pay the same overhead.
- Max latency (3.9-5.3 s) comes from the first seconds after the job starts and from the last batch; the 5 s bound of J4 is not guaranteed at 25 msg/s (5270 ms for one scored row) or at 150 msg/s.
- RAM at these rates: see `infra/README.md`.
