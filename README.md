# ClusterGuard
INFT 4836 · Introduction to Big Data Analytics · Fall 2026

A reproducible historical distributed-log analytics platform. Implements the submitted proposal with Hadoop HDFS, YARN, custom Java MapReduce, PySpark/Spark SQL, Spark ML and Streamlit. This is a development version; actual cluster runs and measured results are still required.

## Architecture
Three HDFS DataNodes (replication 3), one NameNode, one YARN ResourceManager, two NodeManagers and one submission client. All run on a single host in Docker, so this is a multi-process cluster, not three physical machines. Spark runs on YARN. Dashboard runs on the host and reads exported small tables; bulk data remains in HDFS.

## Setup (macOS / Linux)
Install Docker Desktop (Compose v2) and Python 3.10–3.12 on the host. Start Docker. On a 16 GB Mac, close heavy apps and allocate about 9–10 GB RAM and 6 CPU cores to Docker if available. Reserve at least 25 GB disk space. The image uses Java 11, Hadoop 3.4.1 and Spark 3.5.5. These are pinned for reproducibility, not claimed to be latest. Native Hadoop libraries may be unavailable on ARM; Java fallback is expected for many operations. If the image cannot build natively on Apple Silicon, use `DOCKER_DEFAULT_PLATFORM=linux/amd64` for both build and run, noting that emulation affects benchmark results.

Run from the extracted project directory:

```bash
python3 -m unittest discover -s tests -v
bash scripts/cluster.sh
```

Check http://localhost:9870 (HDFS) and http://localhost:8088 (YARN). If startup fails, inspect `docker compose ps` and `docker compose logs --tail=100`. Do not run the next stage until three DataNodes and two NodeManagers have registered.

## Data
```bash
python3 scripts/download.py
bash scripts/ingest.sh
```
Official archive: https://zenodo.org/records/8196385 . Dataset documentation: https://github.com/logpai/loghub . If an automatic download fails, download HDFS_v1.zip and BGL.zip manually and extract HDFS.log, BGL.log and anomaly_label.csv into `data/`. Do not use the 2k-line samples for final evaluation: they are not complete labeled block sequences. Archive and raw logs are excluded from Git. Cite Loghub in the report: J. Zhu et al., *Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics*, ISSRE 2023; refer to the source dataset readmes for original citations and terms.

## Analysis and model
```bash
bash scripts/spark.sh /project/src/pipeline.py
```
HDFS headers are parsed into date/time, severity, component and message. Regex-based event normalization replaces block identifiers, IP addresses and numeric fields. This is a simple template parser, not Drain. Group events by each referenced block, sort by timestamp, use event text to deterministically break ties (same-second true source ordering is unknown). Hash event unigrams and adjacent transition bigrams into 4096 features. Labels are joined only by block ID. The split is a deterministic hash-based 80/20 block split, not temporal; it avoids the same block appearing in both partitions, but does not guarantee independence between blocks from the same incident. Label imbalance is handled using training-only inverse-frequency weights. Logistic regression uses fixed hyperparameters and a 0.5 threshold; no test-set tuning. The rule flags blocks containing WARN, ERROR or FATAL. Both use the same held-out blocks. PR-AUC for the rule uses its binary score and has lower ranking resolution. Predictions and model are stored in HDFS. BGL first-column alert tags are analyzed separately; '-' indicates no alert. No claims of prospective failure prediction.

Inspect artifacts/metrics.json and split_counts.csv. Dashboard shows top 500 test blocks by score; full predictions are in HDFS. A high model score is not necessarily a calibrated probability after class weighting.

## Benchmarks
```bash
python3 scripts/benchmark.py --sizes 100000 --repeats 1  # initial smoke test
python3 scripts/benchmark.py --sizes 100000 1000000 0 --repeats 3  # final runs; 0 means full
```
Both engines count identical `(severity, component)` keys, including malformed records as UNPARSED. This task is distinct from richer pattern extraction. The benchmark alternates engine order, includes job submission and output writes, verifies exact count equality, and records elapsed wall time and throughput. Do not report a speedup until the benchmark runs. JVM startup, Docker resource allocation, filesystem caching and different default shuffle strategies influence results. Record host CPU/RAM, Docker limits, versions and any emulation. Use median timings, disclose repeat count; do not claim universal Spark superiority.

## Fault tolerance
```bash
bash scripts/fault.sh
```
This only stops the project's `datanode3`, captures reports before/during/after, waits for dead-node detection, measures the HDFS read and compares SHA-256 hashes. Restarts the node using a shell trap if interrupted normally. Check `artifacts/fault.json` and the fsck reports; verify that all nodes returned and replication recovered. HDFS reads should continue with surviving replicas; replication 3 cannot be restored while only two nodes are available. This does not establish NameNode high availability or physical host failure tolerance. Run only after ingestion; do not run concurrently with benchmark unless explicitly designing a separate experiment.

## Dashboard
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
streamlit run dashboard.py
```
Open the localhost URL printed by Streamlit. Missing results are explicitly indicated; no fabricated data is embedded.

## Stop
`docker compose down` stops services and retains HDFS volumes. `docker compose down -v` deletes all project HDFS data; only use for an intentional reset. No authentication is configured: this cluster is for an isolated local lab only.

## Verification status
Local parser unit tests, Python syntax, shell syntax, YAML and XML syntax were checked. Docker, Hadoop and PySpark were not installed in the authoring environment, so image builds, distributed jobs, dataset downloads and model metrics have not been verified here. Run the above stages on the target host and keep logs/results before claiming completion.
