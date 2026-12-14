#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p artifacts
c(){ docker compose exec -T client "$@"; }
file=/clusterguard/raw/HDFS.log
c hdfs dfs -test -e "$file"
c hdfs dfsadmin -report > artifacts/fault_before.txt
c hdfs fsck "$file" -files -blocks -locations > artifacts/fsck_before.txt
hash_file(){ c bash -o pipefail -c 'hdfs dfs -cat "$1" | sha256sum' _ "$file" | awk '{print $1}'; }
original=$(hash_file)
trap 'docker compose start datanode3 >/dev/null || true' EXIT
docker compose stop datanode3
# Hadoop dead-node detection may take minutes. Capture immediate state and poll.
c hdfs dfsadmin -report > artifacts/fault_immediate.txt
observed=false
for i in $(seq 1 100); do
  c hdfs dfsadmin -report > artifacts/fault_during.txt
  if grep -q 'Live datanodes (2)' artifacts/fault_during.txt; then observed=true; break; fi
  sleep 5
done
c hdfs fsck "$file" -files -blocks -locations > artifacts/fsck_during.txt || true
start=$SECONDS
if during=$(hash_file); then readable=true; else readable=false; during=''; fi
elapsed=$((SECONDS-start)); identical=false; if [ "$original" = "$during" ] && [ "$readable" = true ]; then identical=true; fi
# Restore regardless of observed results.
docker compose start datanode3
for i in $(seq 1 90); do
  c hdfs dfsadmin -report > artifacts/fault_after.txt
  if grep -q 'Live datanodes (3)' artifacts/fault_after.txt; then break; fi
  sleep 3
done
c hdfs fsck "$file" -files -blocks -locations > artifacts/fsck_after.txt || true
printf '{"dead_node_observed":%s,"readable":%s,"identical_sha256":%s,"read_seconds":%s,"before_sha256":"%s","during_sha256":"%s"}\n' "$observed" "$readable" "$identical" "$elapsed" "$original" "$during" > artifacts/fault.json
trap - EXIT
cat artifacts/fault.json
