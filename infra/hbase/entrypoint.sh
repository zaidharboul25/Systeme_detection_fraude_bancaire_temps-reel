#!/usr/bin/env bash
set -euo pipefail

mkdir -p /data/hbase /data/zookeeper /opt/hbase/logs

echo "[hbase] Starting HBase ${HBASE_VERSION} standalone master/regionserver..."
/opt/hbase/bin/hbase-daemon.sh start master

for i in $(seq 1 30); do
  if nc -z 127.0.0.1 16010 >/dev/null 2>&1 && nc -z 127.0.0.1 2181 >/dev/null 2>&1; then
    break
  fi
  sleep 1
done

# Standalone MiniZooKeeperCluster binds to 127.0.0.1:2181; bridge container IP:2181 -> 127.0.0.1:2181
# so external Java clients on fraud-net (e.g. Hive HBaseStorageHandler) can reach hbase:2181 without a separate ZK JVM.
CONTAINER_IP="$(hostname -i | awk '{print $1}')"
if [ -n "${CONTAINER_IP}" ] && [ "${CONTAINER_IP}" != "127.0.0.1" ]; then
  echo "[hbase] Bridging ZooKeeper ${CONTAINER_IP}:2181 -> 127.0.0.1:2181..."
  socat "TCP-LISTEN:2181,bind=${CONTAINER_IP},reuseaddr,fork" "TCP:127.0.0.1:2181" &
fi

echo "[hbase] Starting HBase Thrift1 server on port 9090..."
/opt/hbase/bin/hbase-daemon.sh start thrift -p 9090 --infoport 9095

trap '/opt/hbase/bin/hbase-daemon.sh stop thrift || true; /opt/hbase/bin/hbase-daemon.sh stop master || true; exit 0' SIGTERM SIGINT

# tail in the background + wait, so the SIGTERM trap runs at once and HBase shuts down cleanly
tail -F /opt/hbase/logs/*.log &
wait $!
