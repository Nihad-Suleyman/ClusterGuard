#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose build namenode
docker compose up -d --no-build
for i in $(seq 1 90); do
  if docker compose exec -T client hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (3)' && docker compose exec -T client yarn node -list 2>/dev/null | grep -q 'Total Nodes:2' && docker compose exec -T client hdfs dfsadmin -safemode get 2>/dev/null | grep -q 'OFF'; then
    echo 'Cluster ready: 3 DataNodes, 2 NodeManagers'; exit 0
  fi
  sleep 3
done
docker compose ps; echo 'Cluster not ready; inspect docker compose logs'; exit 1
