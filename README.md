# ClusterGuard

Distributed system log analytics and anomaly detection | ADA University · INFT 4836 · Fall 2026

ClusterGuard converts historical HDFS and BGL logs into system-health summaries, compares Hadoop MapReduce with Spark, detects anomalous HDFS block sequences and tests data availability during a controlled storage-node outage.

## Architecture

```mermaid
flowchart TD
  A[Loghub HDFS_v1 and BGL] --> B[HDFS: NameNode + 3 DataNodes]
  B --> C[Java MapReduce on YARN]
  B --> D[PySpark on YARN]
  D --> E[Block sequences and hashed features]
  E --> F[Spark ML classifiers]
  C --> G[Benchmark results]
  D --> G
  F --> H[Evaluation artifacts]
  B --> I[DataNode outage experiment]
  G --> J[Streamlit dashboard]
  H --> J
  I --> J
```

Eight Docker containers: one NameNode, three DataNodes, one ResourceManager, two NodeManagers and a submission client. Java 11, Hadoop 3.4.1, Spark 3.5.5. HDFS replication factor 3. All services share one physical host; this is not a production deployment.

## Observed results — 14 December 2026

Experiments ran on an ARM64 MacBook Air with 16 GB host RAM, Docker reporting 10 CPUs and 7.748 GiB RAM. HDFS parsed 11,175,629 lines with zero header parse failures and matched all 575,061 labeled blocks. BGL is a separate dataset containing approximately 4.75 million messages.

| HDFS workload | MapReduce mean (s) | Spark mean (s) |
|---|---:|---:|
| 100,000 | 12.21 | 12.64 |
| 1,000,000 | 13.24 | 14.37 |
| 5,000,000 | 21.65 | 15.61 |
| 11,175,629 | 33.77 | 20.27 |

Three repetitions per engine and workload; all 24 runs verified equal aggregation results. Spark reduced full-workload runtime by approximately 40% (1.67x speedup). Smaller workloads favored MapReduce slightly. Measurements include application startup and output writing.

### Anomaly detection

| Held-out test metric | Severity-rule baseline | Selected Decision Tree |
|---|---:|---:|
| Precision | 6.16% | 93.55% |
| Recall | 48.61% | 99.44% |
| F1 | 10.93% | 96.40% |
| PR-AUC | 5.34% | 98.55% |
| False positives | 25,259 | 234 |
| False negatives | 1,753 | 19 |

The selected tree detected 3,392 of 3,411 anomalous test blocks. Validation F1 was 95.94%. Logistic regression and random forest were also evaluated on validation data.

### Training-size experiment

With a fixed validation set and threshold 0.95, 34,351 training blocks (approximately 10% of the training pool) achieved 95.22% validation F1 in 2.69 seconds of model fitting, versus 95.94% in 15.48 seconds with 345,192 blocks. One sampling repetition; timing excludes feature extraction. The full-pool model remains the final evaluated classifier.

### Fault tolerance

DataNode 3 was stopped, failure observed, and the entire HDFS.log remained readable with identical SHA-256 before and during the outage. The outage read took 18 seconds. After restart, fsck reported all 38 raw-data blocks healthy with three replicas each and no missing or corrupt blocks.

## Reproduce locally

Install Docker Desktop and Python (3.10–3.12 recommended). Allow at least 25 GB free disk and approximately 8–10 GB Docker memory. Run from repository root:

```bash
python3 -m unittest discover -s tests -v
bash scripts/cluster.sh
python3 scripts/download.py
bash scripts/ingest.sh
bash scripts/spark.sh /project/src/pipeline.py
python3 scripts/benchmark.py --sizes 100000 1000000 5000000 0 --repeats 3
bash scripts/fault.sh
bash scripts/spark.sh /project/src/learning_curve.py
```

Run sequentially, not concurrently. Check three live DataNodes and two NodeManagers before ingestion. Learning-curve output refuses to overwrite an existing CSV; use `--out /project/artifacts/learning_curve_new.csv` for a repeat. Other experiments may overwrite their outputs; preserve earlier results first. Dockerfile includes ML dependencies; on existing containers created before the dependency fix, install NumPy, Pandas, SciPy and PyArrow as specified in Dockerfile or recreate using the updated image. Do not rebuild a working cluster merely to view results.

### Dashboard

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m streamlit run dashboard.py
```

Open http://localhost:8501. If results were shared separately, copy the reviewed CSV/JSON files into `artifacts/`; no cluster is needed to browse historical results. HDFS console: http://localhost:9870; YARN: http://localhost:8088; Spark UI during jobs: http://localhost:4040.

## Methodology

Regex parsing extracts header fields; normalization masks block IDs, IPs and standalone numbers. Events are grouped by referenced block, sorted by timestamp and event text to break same-second ties. Event unigrams and adjacent transition bigrams are hashed to 4,096 features. Labels join by block ID. A deterministic hash split gives approximately 60/20/20: 345,192 training, 115,068 validation and 114,801 test blocks. Class weights are derived from training only. Model and threshold selection use validation F1 (PR-AUC as model tie-break); the held-out set evaluates only the selected model and severity-rule baseline. Candidate configurations are fixed: logistic regression (30 iterations, regParam 0.01), decision tree (depth 6), random forest (20 trees, depth 6). Threshold grid 0.05–0.95. BGL alert tags are not HDFS anomaly labels. Benchmark aggregates identical severity/component keys, not full feature engineering.

## Repository layout

- `infra/`, `compose.yaml`, `Dockerfile`: cluster configuration
- `scripts/`: cluster, ingestion, benchmarking and fault experiment commands
- `src/`: Java MapReduce, Spark aggregation, ML and learning curves
- `dashboard.py`: six historical analytics views
- `tests/`: parser checks
- `data/`, `artifacts/`: generated locally, ignored by Git

## Limitations

Block split is not chronological and does not ensure independent incidents across subsets; scores are historical, not proof of prospective failure prediction. Regex templates can retain path-specific identifiers and hashing can collide. Same-second event order is approximate. Weighted classifier scores are not calibrated probabilities. PR-AUC uses approximate Spark evaluation; binary baseline has limited ranking resolution. Models have limited hyperparameter search. Benchmark results reflect one host, workload and configuration, not universal superiority. Node outage tests container-level storage availability, not physical disk or NameNode failure; computational performance during outage was not measured. Dashboard is not live telemetry. The revised image has not been rebuilt from scratch after the dependency fix.

## Data sources

[Loghub](https://github.com/logpai/loghub) · [Dataset archive](https://zenodo.org/records/8196385). Cite J. Zhu et al., *Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics*, ISSRE 2023, and dataset-specific sources. Raw logs are not redistributed here.

## Shutdown

`docker compose down` removes containers but retains named HDFS volumes. **Never use `docker compose down -v` unless intentionally deleting stored datasets and models.** Local lab only; authentication is not configured.
