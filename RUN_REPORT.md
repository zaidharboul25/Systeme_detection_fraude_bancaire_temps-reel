# Run report: real-time bank fraud detection (20 December 2026)

The whole project now runs on this PC, from Kafka to the live dashboard, after eight fixes. The original datasets are not in the repo, so it ran on stand-in data I generated: the pipeline is proven, but the model scores here say nothing about Zaid's real results.

- **Dashboard:** http://localhost:8502
- **API:** http://127.0.0.1:8000 (interactive docs at http://127.0.0.1:8000/docs)

Nothing was committed or pushed, and pushing is disabled in this clone.

## What ran

| Step | Result |
|---|---|
| Cluster | All 9 containers started and became healthy (Hive/Pig and Kafka/HBase/Spark mostly in turn, to save memory) |
| Smoke tests | 4 of 4 documented tests passed |
| Kafka to Bronze | 60,000 messages, 0 lost, 0 duplicated |
| Pig cleaning | 60,000 = 50,000 valid + 300 rejected + 9,700 duplicates |
| Pig, MapReduce, Hive | Same daily counts and amounts on every day |
| Model training and publishing | Done; leakage check passed |
| HBase client profiles | 5,000 profiles seeded |
| Live scorer, 50 messages/s | 7,403 of 7,403 scored, 1,755 alerts, 18 of 20 injected frauds caught |
| Latency, message to alert | Half under 2.0 s, 95% under 3.4 s |
| Hive, HBase and Kafka alert counts | 1,755 in all three |
| API | All endpoints tried answered |
| Automated tests | 42 of 42 passed, including the live one |

## What I fixed

The HBase init and seed scripts were present and worked unchanged.

1. **Missing datasets.** `data/raw` is not in Git. Added `generator/make_sample_data.py`, which follows the documented columns, row counts and defect counts, and never overwrites existing files.
2. **Python packages could not be installed together.** The API and dashboard asked for different `happybase` versions, and the API's one does not load on Python 3.12. The API also lacked the packages Hive needs.
3. **Hive script stopped before saving.** `hive/run_hive_all.py` also picked up queries on alert tables that do not exist yet at that stage.
4. **Scorer lost state when the clock jumped back.** Docker's clock on this PC jumps back 1 to 2.4 s about every 30 s. HBase then hid the newest write, so 471 of 7,403 transactions disappeared from the counters. Writes now always carry an increasing timestamp; two later runs were exact.
5. **Dashboard crashed with several sessions.** They shared one HBase connection without a lock. Reproduced, then fixed.
6. **API client history always failed** for clients with a profile, because it read binary values as text. Fixed, with a test.
7. **Startup scripts.** Hive is now built after the HBase image it depends on; the unused 470 MB `paysim.csv` is optional; host ports can be changed in `infra/.env` (needed here because your other Hadoop cluster used the same ones).
8. **README.** The run steps stopped after Bronze. They now cover the full order, and two commands in `ml/README.md` that could not work were removed.

## What still fails or is limited

- **Model quality is poor on the stand-in data.** Validation AUC-PR is 0.31 (Zaid's published value: 0.75), and only 99 of the 1,755 alerts are real frauds. To get meaningful scores, put Zaid's original files in `data/raw` and rerun from Step 1 of the README.
- **`ml/evaluate.py` and `ml/ablation.py` do not run.** They need version 1 files that no script creates any more. `operating_points.py` covers the current model.
- **`paysim.csv` was not tested**, as it is not available; no job reads it.
- **Docker's clock still jumps.** The scorer tolerates it, but single latency values can be off by about 2 s (some even come out negative).
- **No web front end.** The API can serve a React app from `web/dist`, but that folder is not in the repo.
- **Not retested from zero:** I ran the steps one by one while fixing, not the new README block in one go.

## Good to know

- **Disk C: is down to about 9 GB free** (23 GB before), because of the Docker images.
- `ml/model_v2_metadata.json` now describes the stand-in model, because the API shows it. Restore the original with `git checkout -- ml/model_v2_metadata.json`.
- This run's results and a dashboard screenshot are in `data/eval/run_outputs/`. Zaid's published result pages in `docs/` are unchanged.
- To see live traffic again, rerun Step 5 of the README, using port 8502 if 8501 is taken.
- To stop the cluster and keep its data: `bash infra/stop.sh`.
