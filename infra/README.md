# `infra/` — Local Docker Cluster (WSL2 Low-RAM Setup)

Contains `docker-compose.yml` with three profiles (`core`, `stream`, `batch`), lifecycle scripts (`start.sh`, `stop.sh`), and the HDFS + Kafka bootstrap script (`init_storage.sh`).

---

## 1. Per-Container Memory Limits & Measured Load RSS

Measured via `docker stats --no-stream` while `fraud-spark` (`spark-submit --master local[2]`) actively consumed from `kafka:29092`, wrote/read Parquet on `hdfs://namenode:9000`, wrote to HBase Thrift (`hbase:9090`), and `fraud-hive` queried HBase via `HBaseStorageHandler` (`hbase:2181`).

| Container (`container_name`) | Service / Role | Pinned Version | Profile | JVM Heap Cap | Measured Smoke-Load RSS | Docker `mem_limit` | Host / Internal Endpoints |
|---|---|---|---|---:|---:|---:|---|
| `fraud-namenode` | HDFS NameNode | Hadoop `3.3.6` | `core` | `512 MB` | **`287.5 MiB`** (31.9%) | **`900 MiB`** | `9870` (UI), `namenode:9000` (RPC) |
| `fraud-datanode` | HDFS DataNode (x1) | Hadoop `3.3.6` | `core` | `512 MB` | **`326.3 MiB`** (36.3%) | **`900 MiB`** | `9864`, `9866` |
| `fraud-resourcemanager` | YARN ResourceManager | Hadoop `3.3.6` | `core` | `512 MB` | **`364.5 MiB`** (40.5%) | **`900 MiB`** | `8088` (UI) |
| `fraud-nodemanager` | YARN NodeManager | Hadoop `3.3.6` | `core` | `384 MB` | **`287.5 MiB`** (22.5%) | **`1,280 MiB`** | `8042` (UI) |
| `fraud-kafka` | Kafka Broker + Controller (KRaft, no ZK) | Kafka `3.7.1` | `stream` | `512 MB` | **`347.4 MiB`** (38.6%) | **`900 MiB`** | `INTERNAL`: `kafka:29092`<br>`EXTERNAL`: `localhost:9092` |
| `fraud-hbase` | HBase Standalone + Thrift1 + ZK Bridge | HBase `2.5.8` | `stream` | `512 MB` | **`575.8 MiB`** (56.2%) | **`1,024 MiB`** | `9090` (Thrift), `16010` (UI), `hbase:2181` (ZK) |
| `fraud-spark` | Spark Driver + Executors (`local[2]`, Kafka 0-10 + Hadoop 3 + `happybase`) | Spark `3.5.3` | `stream` | `1,024 MB` | **`485.0 MiB`** (23.7%)* | **`2,048 MiB`** | `docker exec fraud-spark spark-submit --master local[2] ...` |
| `fraud-hive` | HiveServer2 + HBase 2.5.8 `HBaseStorageHandler` aux JARs | Hive `4.0.0` | `batch` | `640 MB` | **`625.1 MiB`** (48.8%) | **`1,280 MiB`** | `10000` (Beeline JDBC), `10002` (UI) |
| `fraud-pig` | Apache Pig CLI Client on Hadoop 3.3.6 | Pig `0.17.0` | `batch` | `512 MB` | **`6.1 MiB`** (0.8%)** | **`768 MiB`** | `docker exec fraud-pig pig ...` |

*\*During the 5-message batch smoke test, `fraud-spark` peaked at `485 MiB`; under sustained Structured Streaming + MLlib scoring (`spark.driver.memory=1g` + PySpark worker), expect **`~1.1 – 1.6 GiB`** within its `2 GiB` limit.*  
*\*\*`fraud-pig` idles at `6.1 MiB` (`sleep infinity`) and uses `~350 – 500 MiB` while submitting a Pig script.*

---

## 2. Total RAM per Profile Combination

| Phase / Profile Combination | Active Containers | Measured Smoke-Load RSS | Expected Sustained Load RSS | Hard Ceiling (`sum(mem_limit)`) | When to Use |
|---|---:|---:|---:|---:|---|
| `core` | 4 | **`1.24 GiB`** (`1,266 MiB`) | `~1.5 – 2.2 GiB` (with YARN tasks) | **`3.89 GiB`** (`3,980 MiB`) | HDFS storage & YARN MapReduce |
| `stream` | 3 | **`1.38 GiB`** (`1,408 MiB`) | `~2.0 – 2.5 GiB` (active streaming) | **`3.88 GiB`** (`3,972 MiB`) | Kafka + HBase + Spark `local[2]` |
| **`core` + `stream`** | **7** | **`2.61 GiB`** (`2,674 MiB`) | **`~3.4 – 4.2 GiB`** | **`7.77 GiB`** (`7,952 MiB`) | **Real-time demo & ML training** |
| **`core` + `batch`** | **6** | **`1.85 GiB`** (`1,897 MiB`) | **`~2.8 – 3.8 GiB`** | **`5.89 GiB`** (`6,028 MiB`) | **Batch cleaning (Pig) & Hive warehouse** (`stream` stopped; keep `hbase` up if querying HBase from Hive) |
| `all` (`core` + `stream` + `batch`) | 9 | **`3.23 GiB`** (`3,305 MiB`) | **`~4.2 – 5.2 GiB`** | **`9.77 GiB`** (`10,000 MiB`) | Full stack simultaneously (incl. Hive-on-HBase analytics) |

---

## 3. Hive-on-HBase (`HBaseStorageHandler`) Notes

Vanilla `apache/hive:4.0.0` includes `hive-hbase-handler-4.0.0.jar` (compiled against Hadoop `3.3.6` and HBase `2.5.8`) but omits the HBase client runtime JARs and launches HiveServer2 with `--skiphbasecp`, causing `java.lang.ClassNotFoundException: org.apache.hadoop.hbase.HBaseConfiguration`.
- **Fix baked into `infra/hive/Dockerfile`**: Multi-stage `COPY --from=fraud-hbase:2.5.8-hadoop3` installs the exact 6 non-SLF4J `hbase mapredcp` JARs (`hbase-shaded-mapreduce-2.5.8-hadoop3.jar`, `audience-annotations-0.13.0.jar`, `htrace-core4-4.1.0-incubating.jar`, `opentelemetry-api-1.15.0.jar`, `opentelemetry-context-1.15.0.jar`, `opentelemetry-semconv-1.15.0-alpha.jar`) into `/opt/hive/auxlib` and `/opt/hive/lib`, plus `hbase-site.xml` pointing to `hbase:2181`.
- **Standalone ZK bridge in `infra/hbase/entrypoint.sh`**: Bridges `<container-ip>:2181 -> 127.0.0.1:2181` via `socat` (`< 2 MB` RAM) so Hive's Java HBase client reaches standalone HBase's embedded ZooKeeper without spawning an extra ZooKeeper JVM.

---

## 4. Lifecycle & Smoke Test Commands

```bash
# 1. Start core + stream profiles
bash infra/start.sh core stream

# 2. Bootstrap HDFS directories and Kafka topics (INTERNAL + EXTERNAL verified)
bash infra/init_storage.sh

# 3. Run end-to-end smoke tests (Host -> Kafka EXTERNAL -> Spark via INTERNAL -> HDFS Parquet + HBase Thrift)
python docs/smoke_tests/_smoke_host_producer.py kafka
docker exec fraud-spark spark-submit --master local[2] /workspace/docs/smoke_tests/_smoke_kafka_hdfs_hbase.py
python docs/smoke_tests/_smoke_host_producer.py hbase

# 4. Start batch profile and run Hive-on-HBase external table smoke test
bash infra/start.sh batch
docker exec fraud-hive /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -f /workspace/docs/smoke_tests/_smoke_hive_hbase.hql

# 5. Stop batch when returning to low-RAM streaming work
bash infra/stop.sh batch
```
