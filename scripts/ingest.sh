#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for f in HDFS.log BGL.log anomaly_label.csv; do test -s "data/$f" || { echo "Missing data/$f"; exit 1; }; done
docker compose exec -T client hdfs dfs -mkdir -p /clusterguard/raw /clusterguard/results
for f in HDFS.log BGL.log anomaly_label.csv; do docker compose exec -T client hdfs dfs -put -f "/project/data/$f" /clusterguard/raw/; done
docker compose logs --no-color --tail=300 namenode datanode1 datanode2 datanode3 > data/cluster-demo.log
docker compose exec -T client hdfs dfs -put -f /project/data/cluster-demo.log /clusterguard/raw/
docker compose exec -T client hdfs dfs -ls /clusterguard/raw
