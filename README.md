# Energy-Efficient Real-Time Pipeline for UK Train Delay Prediction

**MSc Advanced Computer Science dissertation | Tabeel Gill | 2026**

An end-to-end railway data engineering and machine learning project that predicts next-stop arrival delays and evaluates the trade-offs between prediction accuracy, streaming performance, resource utilisation and estimated energy consumption.

The research uses National Rail Darwin data collected over three weeks. The streaming demonstration replays recorded data at a controlled rate through Apache Kafka and performs inference with PyFlink. It is a research prototype, not a live National Rail service.

## Highlights

| Metric | Dissertation result |
|---|---:|
| Raw data collected over three weeks | **53.21 GB** |
| Train service messages processed (Weeks 2–3) | **20.9 million** |
| Stop-level records produced (Weeks 2–3) | **84.0 million** |
| Next-stop records produced (Weeks 2–3) | **29.3 million** |
| Best offline MAE (Random Forest) | **0.247826 min** |
| Best measured streaming throughput (XGBoost) | **75.96 messages/s** |
| Average prediction latency at that throughput | **7.095 ms** |

**Key finding:** Random Forest achieved the strongest offline prediction accuracy, but XGBoost was substantially faster during streaming inference. Under matching test conditions (5,000 messages, parallelism 1, 0.01 s producer delay), XGBoost achieved **2.62× throughput** and **78.5% lower average prediction latency** than Random Forest.

## Architecture

```mermaid
flowchart TD
    subgraph Offline["Offline research pipeline"]
        A["National Rail Darwin feed"] --> B["Decode / decompress raw messages"]
        B --> C["Clean and engineer next-stop features"]
        C --> D["Train and evaluate regression models"]
        D --> E["Export model and preprocessor"]
    end

    subgraph Streaming["Streaming demonstration"]
        C --> F["Recorded CSV replay — Python producer"]
        F --> G["Apache Kafka — darwin-input"]
        G --> H["Local PyFlink — feature extraction and XGBoost inference"]
        E --> H
        H --> I["JSON delay predictions + latency logs"]
    end

    subgraph Monitoring["Monitoring and evaluation"]
        J["cAdvisor — container CPU and memory"] --> K["Prometheus"]
        K --> L["Grafana dashboards"]
        M["CodeCarbon — estimated energy and emissions"]
        H -.-> M
    end

    G -. "container metrics" .-> J
```

The research separated computationally expensive offline cleaning and training from real-time inference. The present implementation runs Kafka and the monitoring stack through Docker Compose and executes the PyFlink job locally on the host. Flink JobManager and TaskManager containers are also defined in the original infrastructure configuration; the local demonstration is not submitted to that Docker Flink cluster.

## Technology stack

| Component | Technology |
|---|---|
| Data source | National Rail Darwin |
| Data preparation | Python, pandas |
| Machine learning | scikit-learn, XGBoost, joblib |
| Event ingestion | Apache Kafka 4.1.2, Kafka Python client |
| Stream processing | Apache Flink / PyFlink 2.2.0 |
| Infrastructure | Docker Compose |
| Monitoring | Prometheus, Grafana, cAdvisor |
| Energy and emissions | CodeCarbon 3.2.6 |
| Development runtime | Python 3.12 |

## Experimental results

### Offline model evaluation — Week 1

The prediction target was the next arrival delay, in minutes. Linear Regression served as a baseline; Random Forest and XGBoost were selected for streaming evaluation.

| Model | MAE (min) ↓ | RMSE (min) ↓ | R² ↑ |
|---|---:|---:|---:|
| Linear Regression | 0.445276 | 1.006503 | 0.993284 |
| **Random Forest** | **0.247826** | **0.789258** | **0.995870** |
| XGBoost | 0.256771 | 0.886149 | 0.994794 |

### Validation on unseen weeks

| Model | Dataset | MAE (min) | RMSE (min) | R² |
|---|---|---:|---:|---:|
| Random Forest | Week 2 | 0.259595 | 0.820367 | 0.994816 |
| Random Forest | Week 3 | 0.258765 | 0.802454 | 0.995300 |
| XGBoost | Week 2 | 0.320899 | 0.937578 | 0.993229 |
| XGBoost | Week 3 | 0.321956 | 0.945433 | 0.993476 |

The cross-week evaluation tests the models against data collected outside the original training week.

### Real-time streaming benchmarks

The dissertation evaluated eight configurations on an Apple M1 Mac with 16 GB RAM. Each experimental run counted 5,000 processed messages. Producer sleep time controlled the replay rate.

| Model | Flink parallelism | Producer delay (s) | Runtime (s) | Throughput (msg/s) | Mean inference latency (ms) |
|---|---:|---:|---:|---:|---:|
| Random Forest | 1 | 0.01 | 172.71 | 28.95 | 32.976 |
| Random Forest | 3 | 0.01 | 174.36 | 28.68 | 33.007 |
| Random Forest | 3 | 0.05 | 270.12 | 18.51 | 33.245 |
| Random Forest | 2 | 0.03 | 188.25 | 26.56 | 33.032 |
| **XGBoost** | **1** | **0.01** | **65.82** | **75.96** | **7.095** |
| XGBoost | 1 | 0.05 | 261.87 | 19.09 | 7.785 |
| XGBoost | 1 | 0.02 | 119.89 | 41.70 | 7.222 |
| XGBoost | 1 | 0.03 | 161.98 | 30.87 | 7.342 |

Throughput is the reported message count divided by total runtime. Prediction latency is the per-record inference measurement, not end-to-end network latency. The results above are from the original dissertation experiments; the repository's default XGBoost demonstration uses parallelism 1 and a 0.03 s producer delay.

### Energy and resource evaluation

The experimental framework tracked CPU and memory usage alongside throughput, latency, runtime and estimated energy consumption.

- The approximately 65-second run recorded **0.000149658 kWh** of estimated energy consumption.
- The approximately 271-second run recorded **0.000602875 kWh**.
- These two examples involve different test configurations; they illustrate the influence of runtime, not a controlled same-configuration model comparison.
- In the reported CodeCarbon table, the CPU and RAM power inputs were constant estimates of 5 W and 3 W. The energy figures are therefore comparative estimates rather than direct physical power measurements.

Prometheus collected container metrics from cAdvisor at 15-second intervals. Grafana visualised CPU and memory; CodeCarbon recorded energy estimates for the experiment.

### Research findings

- Ensemble models reduced prediction error relative to the linear baseline.
- Higher model accuracy did not automatically translate into better real-time processing performance.
- Increasing Random Forest parallelism from 1 to 3 at the same producer delay did not improve measured throughput on the single-machine test setup.
- Ingestion rate, inference cost and runtime must be considered together when evaluating energy efficiency.

*Source: Tabeel Gill (2026),* Energy-Efficient Real-Time Pipeline for UK Train Delay Prediction, *MSc technology dissertation, Chapters 4–6 (printed pages 15–26). Metrics are reported as recorded in the dissertation; throughput display values and the derived comparison percentages are rounded.*

## Demonstration

### Container monitoring — Grafana

![Grafana CPU and memory monitoring from the original dissertation experiments](screenshots/grafana-monitoring.png)

*Original experiment screenshot (Appendix B): container CPU and memory detail, total CPU gauge and memory time series.*

### Streaming inference — PyFlink

![Train delay predictions and per-message latency logged during inference](screenshots/streaming-inference.png)

*Original experiment screenshot (Appendix C): predictions and corresponding per-message inference latency. Negative predictions represent anticipated early arrivals rather than necessarily an error.*

## Repository structure

```text
uk-rail-delay-prediction-pipeline/
├── src/
│   ├── producer.py
│   └── flink_inference.py
├── docker/
│   ├── docker-compose.yml
│   └── prometheus.yml
├── models/
│   ├── xgboost_model.joblib
│   └── xgboost_preprocessor.joblib
├── screenshots/
├── requirements.txt
├── .gitignore
└── README.md
```

The following local directories are created when setting up or running the project:

- `data/` — authorised input CSV.
- `jars/` — Kafka connector and client JARs.
- `results/` — generated CodeCarbon output.

The repository is a portable demonstration of the streaming stage. The large original datasets, full offline training workflow and large Random Forest model are not included in this version.

## Getting started

### Prerequisites

- Python 3.12 and a virtual environment.
- Java 17 (see [Flink 2.2 Java compatibility](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/deployment/java_compatibility/)).
- Docker with Docker Compose.
- An authorised CSV containing the feature columns listed below.
- The XGBoost model and its matching preprocessor in `models/`.

Use a local project path without spaces where possible, because the Flink Python worker launcher can mishandle paths containing spaces. The setup was restored and tested on macOS; other operating systems may need adjustments.

### 1. Install Python dependencies

From the repository root:

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

### 2. Obtain the two Java dependencies

The original demonstration used these exact JAR versions. Download them from Maven Central rather than committing third-party binaries:

```bash
mkdir -p jars
curl -fL -o jars/flink-connector-kafka-4.0.1-2.0.jar \
  https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-kafka/4.0.1-2.0/flink-connector-kafka-4.0.1-2.0.jar
curl -fL -o jars/kafka-clients-4.2.0.jar \
  https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/4.2.0/kafka-clients-4.2.0.jar
```

### 3. Start the local infrastructure

Create a private file named `docker/.env` containing a unique local password:

```dotenv
GRAFANA_ADMIN_PASSWORD=replace-with-your-own-password
```

Do not commit this file. Start the services:

```bash
cd docker
docker compose up -d
docker compose ps
cd ..
```

Create the Kafka topic if it does not already exist:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic darwin-input \
  --partitions 1 --replication-factor 1
```

The Compose file is intended for a trusted local development machine. It uses a single Kafka broker, plaintext Kafka listeners and a privileged cAdvisor container with host mounts. Do not expose these services to the public internet. The original Grafana and cAdvisor image tags use `latest`, so exact versions can vary when rebuilding.

If an older copy of the dissertation containers already exists, reuse the existing working infrastructure or resolve the container name conflict first. Do not delete data volumes just to fix a name conflict.

### 4. Provide the input data

Place your authorised prepared CSV at:

```text
data/darwin_next_stop_dataset_clean.csv
```

Alternatively, set the `DARWIN_CSV` environment variable to the path of your local file. The CSV must contain the following columns:

| Feature | Meaning |
|---|---|
| `current_arr_delay_min` | Current arrival delay in minutes |
| `current_dep_delay_min` | Current departure delay in minutes |
| `planned_travel_time_min` | Scheduled travel time to the next stop |
| `hour_of_day` | Hour of the current observation |
| `current_tpl` | Current railway location identifier |
| `next_tpl` | Next railway location identifier |
| `update_origin` | Origin of the railway update |

The raw Darwin files and full cleaned datasets are not distributed with this repository. Use data obtained and shared in accordance with the applicable data-provider terms. Only load model artefacts that you trust.

### 5. Run the streaming demo

Open two terminals in the repository root.

**Terminal 1 — Inference**

```bash
.venv/bin/python src/flink_inference.py
```

If the Flink worker cannot find Python, or its executable path contains spaces, set `PYFLINK_PYTHON_EXECUTABLE` to the path of a valid Python 3.12 virtual-environment executable **without spaces**, then run the inference script again.

**Terminal 2 — Producer**

```bash
.venv/bin/python src/producer.py
```

Or use a different local dataset:

```bash
DARWIN_CSV="/path/to/your/authorised-dataset.csv" .venv/bin/python src/producer.py
```

The default producer replays up to 5,000 records with a 0.03-second delay between sends. The consumer starts from the earliest available Kafka offsets, so a previously populated topic can contain messages from earlier runs.

The inference script intentionally raises `STOP_JOB` after 5,000 processed messages, replicating the dissertation's fixed-size experiment. This is an experimental stop mechanism, not production-grade graceful termination; the final prediction and buffered outputs may not be emitted. Other errors are separate from this intentional stop.

### 6. View the monitoring tools

| Service | Local address |
|---|---|
| Grafana | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| cAdvisor | http://localhost:8080 |
| Docker Flink dashboard | http://localhost:8081 |

Configure Grafana's Prometheus data source using `http://prometheus:9090` if starting with a fresh Grafana volume. The original dashboards are illustrated above but the dashboard provisioning file is not included in this repository. The local PyFlink job does not appear in the Docker Flink dashboard unless submitted to that cluster.

CodeCarbon writes its output to `results/codecarbon.csv`. On macOS, it may request permission to use PowerMetrics; tracking mode and results can differ from the original experiment.

## Limitations and future work

- Recorded-data replay approximates streaming, but cannot reproduce all the irregular arrival patterns of a live operational feed.
- Results are specific to a single-machine test setup; scaling to a distributed production cluster requires separate evaluation.
- CodeCarbon reported estimated energy consumption, not direct calibrated hardware measurements.
- Further work could investigate Kafka partitioning, checkpointing, adaptive parallelism, resource allocation and live-feed operation.
- A production version would implement graceful stopping, durable prediction outputs and more comprehensive observability.

## About the project

Developed as an MSc Advanced Computer Science dissertation. The repository demonstrates the practical implementation and research findings of an energy-aware streaming machine-learning system, with a focus on reproducibility and the balance between accuracy and operational efficiency.
