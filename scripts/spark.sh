#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose exec -T client spark-submit --master yarn --deploy-mode client --num-executors 2 --executor-cores 1 --executor-memory 1g --driver-memory 1g --conf spark.driver.host=client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.yarn.am.memory=512m --conf spark.dynamicAllocation.enabled=false --conf spark.sql.shuffle.partitions=24 --py-files /project/src/common.py "$@"
