# `docs/smoke_tests/` — Step 1 Infrastructure Smoke Tests

Relocated from `generator/`, `streaming/`, and `hive/` after Step 1 verification so production directories stay clean.

## Commands

```bash
# 1. Publish 5 test messages from host to Kafka EXTERNAL listener (localhost:9092)
python docs/smoke_tests/_smoke_host_producer.py kafka

# 2. Read from Kafka INTERNAL (kafka:29092), write/read HDFS Parquet, write HBase via Thrift
docker exec fraud-spark spark-submit --master local[2] /workspace/docs/smoke_tests/_smoke_kafka_hdfs_hbase.py

# 3. Verify HBase tables from host Thrift client (localhost:9090)
python docs/smoke_tests/_smoke_host_producer.py hbase

# 4. Run Hive external table query over HBaseStorageHandler
docker exec fraud-hive /opt/hive/bin/beeline -u "jdbc:hive2://localhost:10000" -f /workspace/docs/smoke_tests/_smoke_hive_hbase.hql
```
