# Resume notes (paused 21 Dec 2026, 19:50)

Nothing is committed or pushed. The stack was stopped cleanly with `bash infra/stop.sh all`.

## Done

- **XGBoost live model:** 24 per-client features (`streaming/xgb_features.py`), trained on all 999 Kaggle cardholders (`experiments/real_data_models/train_xgb_live.py`). Saved in `models/xgb/`.
- **Fair Random Forest:** the same 24 features and all 999 cardholders, XGBoost random-forest mode with 300 trees. Run `train_xgb_live.py rf24`; saved in `models/rf24/`.
- **Scorer switch:** `--model rf|xgb|rf24`, set by `FRAUD_MODEL` in `infra/.env`; it is currently `xgb`. Zaid's Random Forest in `/models/v2` is untouched.
- **Results on the 150-cardholder sample** (kept in `data/eval/sample150/`), with live scores equal to offline scores:

  | Model | AUC-PR | Frauds caught | Alerts that were fraud | Alerts per 1,000 |
  |---|---|---|---|---|
  | Zaid's Random Forest | 0.782 | 223 of 246 | 14.6 % | 31.4 |
  | XGBoost | 0.987 | 215 of 246 | 98.6 % | 4.5 |

- **New dashboard pages:** "Model comparison" (`dashboard/compare_page.py`) and "Simulate payments" (`dashboard/simulator.py`). The automatic generator is `generator/simulate.py`. Neither page has been tested in the browser yet.
- **HBase:** repaired with HBCK2 and a one-cell change in `hbase:meta` (`hbase:namespace` table state set back to ENABLED). Clean stops and starts work.
- **Data for all 999 cardholders:** `data/raw` now holds them. The 150 sample is in `data/raw_sample150`, and the old HDFS bronze and silver folders are in `*_sample150`.
  - Batch layer: Bronze 1,852,394 rows with offsets OK, Pig silver reconciles exactly, MapReduce done, Hive gold done with the three-way reconciliation OK.

## Interrupted step

`hbase/reset_state.sh` fails at **bootstrap profils**. Zaid's `hbase/bootstrap_profiles.py` collects the history of all 999 clients into the Spark driver, and the Spark container has 2 GB of memory. It most likely runs out of memory; the log `data/eval/logs/reset_rf.log` shows no error line. Fix this first. Two options:
- give the driver more memory (`--driver-memory` and the container's `mem_limit`), or
- process the history in chunks of clients.

## Commands to resume

```bash
cd Systeme_detection_fraude_bancaire_temps-reel
bash infra/start.sh core stream                     # HBase, Kafka, Spark, dashboard, API
bash streaming/run_scorer.sh stop                   # start.sh may auto-start the scorer
# 1. fix the profile bootstrap memory problem (above), then check that it passes:
bash hbase/reset_state.sh                           # expect: HBase profils rows=999, xgb state clients=990
# 2. the three replays on 999 clients (each: reset, scorer, test-period replay, metrics into data/eval/live_metrics_<model>.json)
bash data/eval/logs/run_model.sh rf   200          # Zaid's Random Forest (check the scorer keeps up at 200 msg/s)
bash data/eval/logs/run_model.sh rf24 200          # fair Random Forest
bash data/eval/logs/run_model.sh xgb  200          # XGBoost last, so it is the model left running
# 3. dashboard http://localhost:8502: Model comparison, Simulate payments (manual + automatic); API http://localhost:8000
```

- **Replay time:** at 50 payments/s, the 999-client test period (321,186 payments) takes about 107 minutes. At 200/s it takes about 27 minutes if the scorer keeps up, which is untested.
- **After simulating payments:** run `hbase/reset_state.sh` before any new replay. Simulated payments carry the current time, so older replayed payments would be rejected as out of order.
