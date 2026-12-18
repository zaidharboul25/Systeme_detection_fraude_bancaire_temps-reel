#!/usr/bin/env bash
# Appends `docker stats` of the fraud containers every 10 s to the given file until killed.
while true; do
  echo "$(date +%T) $(docker stats --no-stream --format '{{.Name}}={{.MemUsage}}' fraud-spark fraud-hbase fraud-kafka fraud-namenode fraud-datanode | tr '\n' ' ')" >> "$1"
  sleep 10
done
