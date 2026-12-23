# Systeme_detection_fraude_bancaire_temps-reel

Real-Time Bank Fraud Detection Pipeline (EMSI — Big Data & AI): local end-to-end Lambda/Kappa hybrid fraud detection platform running on Docker in WSL2 (single-node, RAM-constrained).

## Pinned Stack Versions (Single Source of Truth: `README.md` + `infra/docker-compose.yml`)

| Component | Version / Image | Why These Versions Work Together |
|---|---|---|
| Java (inside containers) | OpenJDK `11` (Java `8` inside official Hive 4.0.0 image) | Compatible bytecode/RPC baseline across Hadoop 3.3.6, Spark 3.5.3, Hive 4.0.0, Kafka 3.7.1, and HBase 2.5.8. |
| Hadoop (HDFS + YARN) | `3.3.6` (`apache/hadoop:3.3.6`) | Official Apache image; wire-compatible with Hadoop `3.3.4` bundled in Spark 3.5.3 and Hadoop `3.3.6` bundled in Hive 4.0.0. |
| Apache Spark (MLlib + Structured Streaming) | `3.5.3` (`fraud-spark:3.5.3-kafka-hadoop3` from `apache/spark:3.5.3-scala2.12-java11-python3-ubuntu`) | Meets `>= 3.5` requirement for `dropDuplicatesWithinWatermark`; pre-bundles `spark-sql-kafka-0-10_2.12:3.5.3`, `kafka-clients:3.4.1`, `commons-pool2:2.11.1`, `happybase==1.2.0`, and `numpy==1.24.4`. Runs in `local[2]` mode (`mem_limit: 2g`). |
| Apache Kafka (KRaft mode) | `3.7.1` (`apache/kafka:3.7.1`) | Official KRaft-native image (no ZooKeeper); dual listeners `INTERNAL://kafka:29092` (containers) and `EXTERNAL://localhost:9092` (host). |
| Apache HBase (Standalone + Thrift) | `2.5.8-hadoop3` (`fraud-hbase:2.5.8-hadoop3` on `eclipse-temurin:11-jre-jammy`) | Built for Hadoop 3.3.x; runs Thrift1 (`9090`) for Python `happybase==1.2.0` and exposes embedded ZooKeeper (`hbase:2181`) for Hive `HBaseStorageHandler`. |
| Apache Hive | `4.0.0` (`fraud-hive:4.0.0-hbase2.5.8` from `apache/hive:4.0.0`) | Official Hive 4.0.0 built against Hadoop `3.3.6` and HBase `2.5.8`, augmented with HBase `2.5.8` `hbase mapredcp` shaded aux JARs for `HBaseStorageHandler`. |
| Apache Pig | `0.17.0` (`fraud-pig:0.17.0-hadoop3.3.6` on `apache/hadoop:3.3.6`) | Stable Pig release running batch cleaning jobs on Hadoop 3.3.6 HDFS/YARN. |
| Python (Host Tooling) | `3.11` / `3.12` | Host scripts (`generator/replay.py`, `dashboard/app.py`, `docs/profile_data.py`) using `kafka-python-ng==2.2.3`, `happybase==1.3.0`, `matplotlib==3.10.9`, `streamlit`, `pandas`. |

## Repository Layout

- `infra/` — Docker Compose profiles (`core`, `stream`, `batch`), custom thin Dockerfiles (`spark`, `hbase`, `hive`, `pig`), `start.sh`, `stop.sh`, `init_storage.sh`.
- `generator/` — `replay.py` host transaction stream producer (`localhost:9092`, topic `transactions`, key = `id_client`).
- `pig/` — Apache Pig batch cleaning scripts (`bronze` / noisy data -> `silver`).
- `mapreduce/` — Python Hadoop Streaming MapReduce batch aggregations & cleaning jobs.
- `hive/` — External partitioned warehouse DDLs (`bronze`, `silver`, `gold`) and `HBaseStorageHandler` mappings.
- `ml/` — Leak-free Spark MLlib training & evaluation inside `fraud-spark` (`Recall >= 0.80`, `AUC-PR`, `F1`).
- `streaming/` — Spark 3.5.3 Structured Streaming jobs inside `fraud-spark` (`bronze_writer.py` and real-time scoring + `dropDuplicatesWithinWatermark`).
- `hbase/` — HBase table schemas (`alertes`, `profils`) and Thrift helper utilities.
- `dashboard/` — Real-time Streamlit fraud monitoring dashboard (`< 5 s` end-to-end latency).
- `docs/` — Data profiling (`profile_data.py`) and frozen contracts (`schema.md`).
- `data/raw/` — Local raw datasets (never loaded fully in memory for large files).

## Quick Commands by Step

```bash
# Step 0: Host tools, datasets (data/raw/README.md), data profile
python -m venv .venv && source .venv/bin/activate   # Windows Git Bash: source .venv/Scripts/activate
pip install -r api/requirements.txt -r dashboard/requirements.txt pytest
python generator/make_sample_data.py   # only without the original datasets: writes stand-in data
python docs/profile_data.py

# Step 1: Start the cluster, create HDFS directories, Kafka topics and HBase tables, upload the raw files
# (host port already taken? set NAMENODE_UI_PORT, NAMENODE_RPC_PORT, RM_UI_PORT, NM_UI_PORT in infra/.env)
bash infra/start.sh core stream
bash infra/init_storage.sh
bash infra/upload_raw_to_hdfs.sh --all
bash hbase/init_profils.sh && bash hbase/init_alertes.sh

# Step 2: Replay everything and ingest Bronze (stop the writer with Ctrl+C once verify_bronze_offsets.py shows 60,000 rows)
# Run docs/smoke_tests only after this: they publish to the same topic.
python generator/replay.py --source both --rate 0
docker exec -it fraud-spark spark-submit --master 'local[2]' /workspace/streaming/bronze_writer.py

# Step 3: Batch layer (Pig Silver, Java MapReduce, Hive Gold)
bash infra/stop.sh stream && bash infra/start.sh core batch
bash pig/run_pig_silver.sh 2 && bash mapreduce/run_mr.sh
python hive/run_hive_all.py && python docs/reconcile_daily_counts.py

# Step 4: Train and publish /models/v2
bash infra/stop.sh batch && bash infra/start.sh core stream
for job in train.py sanity.py save_model.py operating_points.py "threshold.py --git-hash $(git rev-parse HEAD)" score_smoke.py; do
  docker exec fraud-spark bash -c "spark-submit --master 'local[2]' /workspace/ml/$job"
done

# Step 5: Seed the profiles, start the scorer, replay the test period, open the dashboard and the API
bash hbase/reset_state.sh && bash streaming/run_scorer.sh start
python generator/replay.py --from-date 2026-06-04 --to-date 2026-06-30 --rate 50 --fraud-burst 20 --burst-interleave
streamlit run dashboard/app.py --server.port 8501
uvicorn api.main:app --host 127.0.0.1 --port 8000

# Hive views over the HBase alerts (Hive must be running)
docker compose -f infra/docker-compose.yml --profile batch up -d --no-deps hive-server
docker exec fraud-hive /opt/hive/bin/beeline -u jdbc:hive2://localhost:10000 -f /workspace/hive/hbase_alertes.hql
python hive/run_hbase_queries.py
```

## Running the demo without a terminal

- **Start and stop.** `bash infra/start.sh` once creates the containers. After that, `bash infra/stop.sh` only stops them (`--remove` deletes them, `--volumes` also wipes the data). Stopped containers stay listed in Docker Desktop under the project `fraud-detection-bd`: press Start on the project to bring everything back.
- **The live scorer starts itself.** When the API container comes up, it waits for HBase and Spark to be healthy, then starts the scorer with the last model used (`data/eval/active_model.txt`, else `FRAUD_MODEL` from `infra/.env`).
- **Everything else is a button** in the dashboard (http://localhost:8502):
  - *Demo controls*: start or switch the scorer model (XGBoost, fair Random Forest, Zaid's Random Forest), replay the test period, and reset the live state (asks for confirmation).
  - *Pipeline*: the live path and the batch path as a graph, with each stage's state and numbers.
  - *Batch jobs*: the last Pig, MapReduce and Hive runs and Hive's 10 query results, with a confirmed *Run again* per job.
  - *Import a dataset*: upload labelled payments (or use `data/samples/import_sample.csv`, made by `generator/make_import_sample.py`), stream them through Kafka and get the confusion matrix, precision, recall, F1, AUC-PR and alerts per 1,000.
  - *Simulate payments*: one payment by hand, or an automatic generator with speed and fraud share.
- The buttons run fixed commands only (`api/control.py`): the API container has the Docker socket and the docker client, and there is no free-text command.
