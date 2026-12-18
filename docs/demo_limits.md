# Demo limits (Step 5c, item 3)

Measured on the 7,552-row test period (06-04..06-30), clean source, state reset (cutoff 2026-06-03) before each rate, supervised scorer (`scripts/run_scorer.sh`, `local[2]`, trigger 1 s). `t1 - t0` = HBase `score:scored_at_ms` minus the Kafka record timestamp. One run per rate. Reproduce: `bash streaming/knee_run.sh <rate>`.

| Rate (msg/s) | Duration | Scored rows t1-t0 median / p95 / max (ms) | Alerts t1-t0 median / p95 / max (ms) | Mean batch (ms) | Batches |
|---:|---:|---|---|---:|---:|
| 25 | 302 s | 1746 / 2799 / 5270 | 1746 / 2726 / 4550 | 1176 | 227 |
| 50 | 151 s | 1492 / 2357 / 3928 | 1476 / 2306 / 3888 | 1060 | 131 |
| 100 | 76 s | 1481 / 2590 / 3948 | 1438 / 2470 / 3928 | 1010 | 64 |
| 150 | 50 s | 1528 / **4109** / 5254 | 1506 / **4112** / 5220 | 1330 | 41 |

(Mean batch = mean of `batch_ms` over the run; the median/p95/max of `batch_ms` are in the run logs: 150 msg/s has p95 2748 ms and max 3594 ms, i.e. batches no longer fit the 1 s trigger and rows queue.)

## Max measured rate and demo rate

- **Highest rate with p95 < 3000 ms: 100 msg/s** (2590 ms scored rows, 2470 ms alerts); 150 msg/s breaks it.
- **Demo rate: 50 msg/s.**
  - *p95 margin*: 2357 ms at 50 msg/s leaves about 640 ms below the 3000 ms bound, against about 410 ms at 100 msg/s; one run per rate, so a margin that thin is not safe on a loaded laptop.
  - *Readability*: 50 msg/s gives about 4.7 alerts/s (706 alerts in 151 s), a feed a person can follow; 100 msg/s doubles it to about 9.4 alerts/s.
  - *Tail*: at 50 msg/s the slowest rows are only cold-start rows (below); 100 msg/s adds 400 ms of p95 and reaches the 150 msg/s knee sooner under any extra load (Hive queries, dashboard polling).

## Tail diagnosis (rows with t1-t0 > 4000 ms)

Two more runs (25 and 50 msg/s, state reset each time, per-batch timeline in `data/eval/logs/scorer_tail_<rate>.log`, `streaming/tail_diag.py`):

| Rate | Rows > 4 s | Which batch | What it was doing |
|---:|---:|---|---|
| 25 | 26 / 7,552 | all in batch 2 (70 rows, 2342 ms, `read_ms` 1614) | second batch after the very first data; batch 1 had taken 2538 ms |
| 50 | 18 / 7,552 | all in batch 2 (137 rows, 2074 ms, `parquet_ms` 692, `hbase_put_alerts_ms` 122) | same: rows that arrived during the 2476 ms batch 1 wait for batch 2 |

**Verdict: cold start, not periodic and not random.** After batch 2 no row exceeds 4 s, and no later batch exceeds 2.7 s except the last one (tiny, idle). No HBase flush, Parquet commit or GC pattern shows up as repeating slow batches. The first batch costs about 2.5 s against a 1.0-1.1 s median, so about 1.4 s extra, below the 1.5 s threshold set for a fix; it only affects the first 5 seconds after the first message. The demo script therefore starts the replay a few seconds before the audience looks at the feed.

## Notes

- The 25 msg/s point is not faster than 50 or 100: the cost per batch is mostly fixed (Kafka read plus dedupe state about 430-670 ms, model about 250 ms, Parquet about 220 ms), so small batches pay the same overhead.
- Max latency (3.9-5.3 s) comes from the first seconds after the job starts and from the last batch; the 5 s bound of J4 is not guaranteed at 25 msg/s (5270 ms for one scored row) or at 150 msg/s.
- RAM at these rates: see `infra/README.md`.
