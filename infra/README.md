# `infra/` — Local Docker Cluster (WSL2 Low-RAM Setup)

Contains `docker-compose.yml` with three profiles (`core`, `stream`, `batch`), lifecycle scripts (`start.sh`, `stop.sh`), and storage/upload scripts (`init_storage.sh`, `upload_raw_to_hdfs.sh`).

---

## 1. Per-Container Memory Limits & Measured Load RSS

Measured via `docker stats --no-stream` across two real workloads:
- **Stream workload (`core` + `stream`)**: `fraud-spark` (`local[2]`) streaming 60,000 messages from `kafka:29092` into HDFS Bronze Parquet + HBase Thrift writes.
- **Batch workload (`core` + `batch`, with `stream` STOPPED)**: Pig `clean_transactions.pig` running on YARN MapReduce over 60,000 Bronze Parquet rows, Java MapReduce `DailySilverStatsJob` on YARN, and Hive 4.0.0 executing dynamic-partition Silver/Gold queries & AS-OF window functions.

| Container (`container_name`) | Service / Role | Pinned Version | Profile | JVM Heap Cap | Measured Peak Load RSS | Docker `mem_limit` | Host / Internal Endpoints |
|---|---|---|---|---:|---:|---:|---|
| `fraud-namenode` | HDFS NameNode | Hadoop `3.3.6` | `core` | `512 MB` | **`374.4 MiB`** (41.6%) | **`900 MiB`** | `9870` (UI), `namenode:9000` (RPC) |
| `fraud-datanode` | HDFS DataNode (x1) | Hadoop `3.3.6` | `core` | `512 MB` | **`405.6 MiB`** (45.1%) | **`900 MiB`** | `9864`, `9866` |
| `fraud-resourcemanager` | YARN ResourceManager | Hadoop `3.3.6` | `core` | `512 MB` | **`392.6 MiB`** (43.6%) | **`900 MiB`** | `8088` (UI) |
| `fraud-nodemanager` | YARN NodeManager (`min=256m, max=1024m`) | Hadoop `3.3.6` | `core` | `384 MB` | **`589.8 MiB`** (46.1%)* | **`1,280 MiB`** | `8042` (UI) |
| `fraud-kafka` | Kafka Broker + Controller (KRaft, no ZK) | Kafka `3.7.1` | `stream` | `512 MB` | **`347.4 MiB`** (38.6%) | **`900 MiB`** | `INTERNAL`: `kafka:29092`<br>`EXTERNAL`: `localhost:9092` |
| `fraud-hbase` | HBase Standalone + Thrift1 + ZK Bridge | HBase `2.5.8` | `stream` | `512 MB` | **`575.8 MiB`** (56.2%) | **`1,024 MiB`** | `9090` (Thrift), `16010` (UI), `hbase:2181` (ZK) |
| `fraud-spark` | Spark Driver + Executors (`local[2]`, Kafka 0-10 + Hadoop 3 + `happybase`) | Spark `3.5.3` | `stream` | `1,024 MB` | **`485.0 MiB`** (23.7%)** | **`2,048 MiB`** | `docker exec fraud-spark spark-submit --master local[2] ...` |
| `fraud-hive` | HiveServer2 + HBase 2.5.8 `HBaseStorageHandler` aux JARs | Hive `4.0.0` | `batch` | `640 MB` | **`1,052.7 MiB`** (82.2%)*** | **`1,280 MiB`** | `10000` (Beeline JDBC), `10002` (UI) |
| `fraud-pig` | Apache Pig CLI Client + `parquet-pig-bundle:1.10.1` | Pig `0.17.0` | `batch` | `512 MB` | **`330.2 MiB`** (43.0%)**** | **`768 MiB`** | `docker exec fraud-pig pig -x mapreduce ...` |

*\*`fraud-nodemanager` idles at `~288–328 MiB` and reaches **`589.8 MiB`** while running YARN ApplicationMaster (`-Xmx320m`) + Map/Reduce containers (`-Xmx350m`).*  
*\*\*`fraud-spark` measured `464–485 MiB` during 60k Bronze ingestion; expect `~1.1 – 1.6 GiB` during Spark MLlib training & stateful Structured Streaming scoring.*  
*\*\*\*`fraud-hive` idles at `~488 MiB` and peaks at **`1.028 GiB`** (`1,052.7 MiB / 1.25 GiB`) during local Tez dynamic-partition Gold inserts & AS-OF window functions.*  
*\*\*\*\*`fraud-pig` idles at `~6–31 MiB` and uses **`330.2 MiB`** while orchestrating a multi-stage Pig MapReduce DAG.*

---

## 2. Total RAM per Profile Combination (Measured Under Real Load)

| Phase / Profile Combination | Active Containers | Measured Active Load RSS | Hard Ceiling (`sum(mem_limit)`) | When to Use |
|---|---:|---:|---:|---|
| `core` | 4 | **`1.24 – 1.60 GiB`** (`1,266 – 1,636 MiB`) | **`3.89 GiB`** (`3,980 MiB`) | HDFS storage & YARN Java MapReduce |
| `stream` | 3 | **`1.38 GiB`** (`1,408 MiB`, up to `~2.4 GiB` w/ ML scoring) | **`3.88 GiB`** (`3,972 MiB`) | Kafka + HBase + Spark `local[2]` |
| **`core` + `stream`** (`batch` stopped) | **7** | **`2.53 – 2.61 GiB`** (Bronze stream; `~3.5 – 4.2 GiB` w/ ML scoring) | **`7.77 GiB`** (`7,952 MiB`) | **Step 2 & Real-Time Demo** |
| **`core` + `stream` + scoring job** (`fraud_scorer.py`, `local[2]`) | **7** | **`3.64 GiB`** (`3,723 MiB`) idle-streaming; **`~4.19 GiB`** (`4,294 MiB`) at peak under 50 msg/s (peaks: spark `1,475`, hbase `804`, kafka `534`, namenode `409`, datanode `401` MiB; resourcemanager/nodemanager at their idle `378`/`293` MiB) | **`7.77 GiB`** (`7,952 MiB`) | **Step 5b: Kafka scoring job** |
| **`core` + `stream` + `fraud-hive` only + scoring job** (HiveServer2 over HBase `alertes`; Pig client not started) | **8** | **`5.04 GiB`** (`5,158 MiB`) peak simultaneous, sampled every 5 s at 100 msg/s plus Hive queries (hive `1,154`, spark `1,228`, hbase `773`, datanode `496`, namenode `430`, kafka `417`, resourcemanager `378`, nodemanager `283` MiB) | **`9.02 GiB`** (`9,232 MiB`) | **Step 5c: Hive on HBase + demo** |
| **`core` + `batch`** (`stream` stopped) | **6** | **`2.40 GiB`** (Pig YARN MR load)<br>**`2.52 GiB`** (Hive Tez Gold load) | **`5.89 GiB`** (`6,028 MiB`) | **Step 3: Pig Silver + Java MR + Hive Gold** |
| **`core` + standalone `fraud-spark`** (Kafka/HBase stopped) | **5** | **`1.48 GiB`** after model tuning completed; Spark idle sample `7.6 MiB` | **`5.89 GiB`** (`6,028 MiB`) | Step 4 model tuning with Spark `3.5.3`, `local[2]`, 2 GiB container cap |
| `all` (`core` + `stream` + `batch`) | 9 | **`3.23 – 3.95 GiB`** | **`9.77 GiB`** (`10,000 MiB`) | Full stack simultaneously (e.g. Hive-on-HBase) |

*WSL2/Docker VM: no `.wslconfig` is set, Docker reports `15.5 GiB` available (`MemTotal 16,629,571,584 B`), so the 5c peak uses about a third of it.*

*Step 4 model tuning ran the pinned Spark image as a standalone container on `fraud-net`, without starting the Compose `stream` profile (Kafka and HBase remained stopped). The reported load is a post-run sample, not a peak measurement.*

---

## 3. YARN & Hive-on-HBase Tuning Summary

- **YARN Low-RAM Tuning (`infra/hadoop.env`)**: `yarn.scheduler.minimum-allocation-mb=256`, `yarn.scheduler.maximum-allocation-mb=1024`, `yarn.nodemanager.resource.memory-mb=1024`, and `am/map/reduce.memory.mb=512` (`-Xmx320m` / `-Xmx350m`) keep YARN containers comfortably inside `fraud-nodemanager`'s `1280m` Docker limit without OOM kills.
- **Hive-on-HBase (`infra/hive/Dockerfile`)**: Bundles HBase `2.5.8` `hbase mapredcp` shaded aux JARs (`hbase-shaded-mapreduce-2.5.8-hadoop3.jar` + OpenTelemetry/HTrace/Audience annotations) and cleans stale `/tmp/*.pid` files on container restart.

---

## 4. Lifecycle Commands

```bash
# Step 2 / Streaming mode (core + stream)
bash infra/stop.sh batch
bash infra/start.sh core stream

# Step 3 / Batch mode (core + batch, stream stopped)
bash infra/stop.sh stream
bash infra/start.sh core batch

# Smoke tests (located in docs/smoke_tests/)
docker exec fraud-pig pig -x mapreduce /workspace/pig/smoke_yarn.pig
```
