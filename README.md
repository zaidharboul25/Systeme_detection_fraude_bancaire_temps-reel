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
| Python (Host Tooling) | `3.11` / `3.12` | Host scripts (`generator/replay.py`, `dashboard/app.py`, `docs/profile_data.py`) using `kafka-python-ng==2.2.3`, `happybase==1.2.0`, `matplotlib==3.10.9`, `streamlit`, `pandas`. |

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
# Step 0: Profile raw datasets and verify frozen schema
python docs/profile_data.py

# Step 1: Start cluster profiles and initialize HDFS + Kafka topics
bash infra/start.sh core stream
bash infra/init_storage.sh

# Step 2: Replay transactions from host & ingest Bronze via fraud-spark
python generator/replay.py --rate 50 --limit 1000
docker exec fraud-spark spark-submit --master local[2] /workspace/streaming/bronze_writer.py
```
