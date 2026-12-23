#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

# Initializes HDFS directory tree (/datalake/*, /models, /checkpoints)
# and Kafka topics (`transactions` w/ 3 partitions, `alertes` w/ 3 partitions)
# using the INTERNAL container listener (kafka:29092) and verifying EXTERNAL (localhost:9092).

KAFKA_INTERNAL_BOOTSTRAP="kafka:29092"
KAFKA_EXTERNAL_BOOTSTRAP="localhost:9092"

HDFS_DIRS=(
  "/datalake"
  "/datalake/raw"
  "/datalake/raw/clients"
  "/datalake/raw/commercants"
  "/datalake/raw/transactions"
  "/datalake/raw/sale"
  "/datalake/raw/paysim"
  "/datalake/bronze"
  "/datalake/bronze/transactions"
  "/datalake/bronze/quarantine"
  "/datalake/silver"
  "/datalake/silver/transactions"
  "/datalake/silver/paysim"
  "/datalake/gold"
  "/datalake/gold/scored_transactions"
  "/datalake/gold/daily_kpis"
  "/models"
  "/checkpoints"
  "/checkpoints/bronze"
  "/checkpoints/scorer"
  "/user/hive/warehouse"
  "/tmp/hive"
)

init_hdfs() {
  if ! docker ps --format '{{.Names}}' | grep -qx 'fraud-namenode'; then
    echo "[init_storage] 'fraud-namenode' is not running -> skipping HDFS initialization."
    return 0
  fi

  echo "[init_storage] Waiting for HDFS NameNode to leave safe mode..."
  docker exec fraud-namenode /opt/hadoop/bin/hdfs dfsadmin -safemode wait >/dev/null

  echo "[init_storage] Creating HDFS directory tree..."
  docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -mkdir -p "${HDFS_DIRS[@]}"
  docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -chmod -R 777 /datalake /models /checkpoints /user /tmp

  echo "[init_storage] HDFS root layout:"
  docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -ls /
  echo "[init_storage] HDFS /datalake layout:"
  docker exec fraud-namenode /opt/hadoop/bin/hdfs dfs -ls /datalake
}

init_kafka() {
  if ! docker ps --format '{{.Names}}' | grep -qx 'fraud-kafka'; then
    echo "[init_storage] 'fraud-kafka' is not running -> skipping Kafka topic creation."
    return 0
  fi

  echo "[init_storage] Creating Kafka topics via INTERNAL listener (${KAFKA_INTERNAL_BOOTSTRAP})..."
  docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${KAFKA_INTERNAL_BOOTSTRAP}" \
    --create --if-not-exists \
    --topic transactions \
    --partitions 3 \
    --replication-factor 1

  docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${KAFKA_INTERNAL_BOOTSTRAP}" \
    --create --if-not-exists \
    --topic alertes \
    --partitions 3 \
    --replication-factor 1

  # results of simulated payments (generator/simulate.py), read by the dashboard's simulator page
  docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${KAFKA_INTERNAL_BOOTSTRAP}" \
    --create --if-not-exists \
    --topic sim_results \
    --partitions 1 \
    --replication-factor 1

  echo "[init_storage] Verifying Kafka topics via EXTERNAL listener (${KAFKA_EXTERNAL_BOOTSTRAP}):"
  docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${KAFKA_EXTERNAL_BOOTSTRAP}" \
    --describe --topic transactions
  docker exec fraud-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${KAFKA_EXTERNAL_BOOTSTRAP}" \
    --describe --topic alertes
}

init_hdfs
echo ""
init_kafka
echo ""
echo "[init_storage] Storage and messaging bootstrap complete."
