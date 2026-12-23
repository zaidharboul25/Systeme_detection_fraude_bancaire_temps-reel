# Plan checks (21 Dec 2026)

Four checks from the project plan, run on the local stack after the three 999-client replays. Each section gives the
command, so it can be run again.

## 1. Models on the same test set: Spark MLlib Random Forest, XGBoost, Keras

The three models use the same 24 per-client features (`streaming/xgb_features.py`). They are trained on the same days:
1,226,927 payments up to the validation period. Each model's alert threshold uses the same rule on the same
304,281 validation payments: the highest score that still catches 90 % of the validation frauds. All three are then
scored on the same test set, which no model saw during training: 321,186 payments from 4 Jun 2026, from all 999
cardholders, with 1,122 frauds.

| Model | AUC-PR | Frauds caught | Alerts that were fraud | F1 | False alarms | Alerts per 1,000 |
|---|---:|---:|---:|---:|---:|---:|
| XGBoost (the live model) | 0.974 | 1,004 (89.5 %) | 97.6 % | 0.934 | 25 | 3.20 |
| Keras MLP 128-64 | 0.944 | 987 (88.0 %) | 92.8 % | 0.903 | 77 | 3.31 |
| Random Forest, Spark MLlib | 0.909 | 990 (88.2 %) | 71.3 % | 0.789 | 399 | 4.32 |

XGBoost leads on every measure. At the same 90 % recall target, the Spark Random Forest raises 16 times more false
alarms than XGBoost (399 against 25).

- **Random Forest:** Spark MLlib 3.5.3 `RandomForestClassifier` with 100 trees, depth 12, `sqrt` features per split
  and at least 5 rows per leaf. It trained in fraud-spark (`local[3]`, 1.5 GB driver) in 431 s, with the live scorer
  paused to free memory.
- **XGBoost:** `models/xgb/model.json`, the model the live scorer runs, not a retrain.
- **Keras:** 3.12, layers 128-64 with ReLU and dropout 0.2, Adam optimiser, early stopping on validation AUC-PR. It
  ran 30 epochs in 66 s on CPU. It is offline only, because the Spark image has no TensorFlow.

Commands:

```
python experiments/real_data_models/same_test_set.py export
docker exec fraud-spark spark-submit --master 'local[3]' --driver-memory 1500m /workspace/ml/spark_rf_same_test.py
python experiments/real_data_models/same_test_set.py score
python experiments/real_data_models/train_keras_live.py
```

Results: `experiments/real_data_models/same_test_set.json` and `keras_results.json`. The dashboard's Model comparison
page reads them.

The live pipeline gives the same XGBoost scores. The whole test period was replayed through Kafka at 200 payments per
second, in 1,571 s. The scorer scored all 321,186 payments, with none missing. The live AUC-PR is 0.9745, with 1,004
frauds caught and 25 false alarms, the same as offline. The largest gap between a live and an offline score is 5e-10.

Earlier models, archived on disk (`/models/v2`, `models/rf24`, `data/eval/live_metrics_*.json`):

- Zaid's Random Forest: 25 features, trained on 150 clients. Replayed live: AUC-PR 0.735, 9,373 false alarms.
- XGBoost in random-forest mode on the 24 features: AUC-PR 0.925, 189 false alarms.

## 2. Latency, Kafka to alert

Setup: 300 simulated payments at 5 per second, 15 % of them fraud-like, with ids `SIM-...` so they are left out of the
metrics. The scorer was running XGBoost with no backlog and a 1 s micro-batch trigger.

| Step, from when the payment is sent | p50 | p95 | max |
|---|---:|---:|---:|
| Scored (answer on Kafka `sim_results`) | 2.8 s | 6.0 s | 9.1 s |
| Alert row written in HBase (Kafka timestamp to row committed, `latency_ms`) | 2.7 s | 6.9 s | 8.7 s |
| Alert visible in `GET /api/alerts` | 2.8 s | 6.9 s | 8.7 s |

All 300 payments were scored, and all 25 alerts reached the API. 23 of the 25 alerts showed up in under 5 s. The
median is well inside 5 s, but the p95 is not: a payment that arrives just after a micro-batch starts waits for the
next batch. On this laptop, one batch with the per-client state lookup takes about 1 to 3 s.

Command: `python experiments/plan_checks/latency_check.py`. Output: `data/eval/latency_check.json`.

## 3. Restart from the Kafka checkpoint

Setup: 1,500 simulated payments at 20 per second. The scorer was taken down at 20 s and started again at 50 s, while
payments kept arriving in Kafka. This was run twice: once with a normal stop from the Demo controls API, and once with
a crash (`kill -9` on the Spark driver).

| Mode | Sent | Answered | Lost | Answered twice | Increase in the `scored` counter | Caught up after |
|---|---:|---:|---:|---:|---:|---:|
| Normal stop | 1,500 | 1,500 | 0 | 0 | 1,500 | 91 s |
| Crash (`kill -9`) | 1,500 | 1,500 | 0 | 0 | 1,500 | 91 s |

On restart, the scorer resumed from its checkpoint. It scored the roughly 590 payments that had piled up in Kafka
while it was down. It lost none, and it scored none twice.

Commands: `python experiments/plan_checks/restart_check.py` and `... --hard`. Output:
`data/eval/restart_check.json` and `restart_check_hard.json`.

## 4. Hive over HBase

The external table `fraud_dw.alertes_hbase` uses `HBaseStorageHandler` on the HBase table `alertes`
(`hive/hbase_alertes.hql`), with the view `alertes_v` on top. Its queries ran on the alerts from the XGBoost replay.

| Source | Alerts |
|---|---:|
| Hive (`alertes_hbase`) | 1,029 |
| HBase `alertes` scan | 1,029 |
| Kafka `alertes` topic since the reset | 1,029 |

The three counts are equal, so Hive reads the live alerts in HBase directly, with no copy.

The query results are in `docs/hive_on_hbase_results.md` (`python hive/run_hbase_queries.py`). Hive was started for
this check and stopped afterwards, because it takes about 1 GB.
