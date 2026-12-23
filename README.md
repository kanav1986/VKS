# VKS End-to-End Sensor Data Pipeline

An end-to-end IoT telemetry ingestion, streaming, batch aggregation, and visualization pipeline running on **VMware vSphere Kubernetes Service (VKS)**. 
All workloads enforce **Kubernetes Restricted Pod Security Standards** 
(non-root execution, `RuntimeDefault` seccomp profiles, dropped Linux capabilities, and read-only root filesystems where applicable).


---

## Architecture Overview

```text
[Sensor Simulator] ──(HTTP POST / 1h)──► [Apache NiFi] ──(Stream JSON)──► [Apache Kafka 3.9]
  Python 3.12                             Port 8081                        KRaft | 10Gi vSAN PVC
  sensor-01..05 (1–10)                    ListenHTTP & PublishKafka        Topic: sensor-events
                                                                                  │
                                                       ┌──────────────────────────┘
                                                       ▼ (Every 2 hours: 0 */2 * * *)
                                         ┌───────────────────────────┐
                                         │   Apache Airflow 2.10.4   │
                                         │   (KubernetesExecutor)    │
                                         │             │             │
                                         │    ┌────────▼────────┐    │
                                         │    │ Apache Spark    │    │──(Write Parquet / S3A)──► [MinIO Object Storage]
                                         │    │ 3.5.3 (PodOp)   │    │                            Namespace: minio
                                         │    └────────▲────────┘    │                            s3a://sensor-data/aggregated/
                                         │             │             │                                    │
                                         │    ┌────────▼────────┐    │                                    ▼
                                         │    │ PostgreSQL 16.6 │    │                         [Streamlit Dashboard]
                                         │    │ (Metadata DB)   │    │                          LoadBalancer (Port 80)
                                         │    │ 5Gi vSAN PVC    │    │                          Python 3.12 + s3fs
                                         │    └─────────────────┘    │
                                         └───────────────────────────┘
```

### Pipeline Stages

1. **Data Generation (`sensor-simulator.yaml`)**
   - Lightweight `python:3.12-slim` container simulating 5 sensors (`sensor-01` through `sensor-05`).
   - Emits JSON telemetry (`device_id`, `temperature` on a weighted `1–10` scale, and UTC `timestamp`) for all sensors every **1 hour** (`INTERVAL_SEC=3600`) via HTTP POST to NiFi.
2. **Ingestion (`Apache NiFi`)**
   - Listens on port `8081` (`/sensors`), buffers incoming JSON events, and publishes them to Kafka (`sensor-events`).
3. **Event Backbone (`kafka-deploy.yaml`)**
   - Single-node, ZooKeeper-less **Apache Kafka 3.9.0 (KRaft)** `StatefulSet` (`kafka.data-pipeline-demo.svc.cluster.local:9092`).
   - Backed by a **10Gi vSAN PVC** (`vsan-default-storage-policy`).
4. **Orchestration & Compute (`airflow/values.yaml` & `pipeline-script.yaml`)**
   - **Apache Airflow 2.10.4 (`KubernetesExecutor`):** Schedules the `vks_end_to_end_sensor_pipeline` DAG every **2 hours** (`0 */2 * * *`), using **PostgreSQL 16.6** (`5Gi` vSAN PVC) to persist internal DAG run and task metadata.
   - **Apache Spark 3.5.3 (`KubernetesPodOperator`):** Spins up an ephemeral Spark container per run, consumes `sensor-events` from Kafka, aggregates `reading_count` and `avg_temperature` per `device_id`, and writes Parquet output over S3A.
5. **Object Storage (`MinIO`)**
   - Stores aggregated Parquet datasets in the `minio` namespace (`demo-minio.minio.svc.cluster.local:9000`) under `s3a://sensor-data/aggregated/`.
6. **Visualization & UI (`streamlit.yaml`)**
   - `python:3.12-slim` Streamlit dashboard exposed via a Kubernetes `LoadBalancer` on port `80`.
   - Reads Parquet files directly from MinIO via `s3fs` (with 30-second caching) to render device KPIs, temperature bar charts, and raw summary tables.

---

## Repository Structure

```text
data-demo/
├── airflow/
│   └── values.yaml            # Helm values for Airflow 2.10.4 (KubernetesExecutor + PostgreSQL)
├── kafka-deploy.yaml          # Single-node Kafka 3.9.0 KRaft StatefulSet & ClusterIP Service
├── pipeline-script.yaml       # ConfigMap containing PySpark ETL script & Airflow DAG
├── sensor-simulator.yaml      # ConfigMap & Deployment for hourly Python sensor simulator
├── streamlit.yaml             # ConfigMap, Deployment & LoadBalancer Service for Streamlit UI
└── README.md                  # Pipeline architecture and deployment guide
```

---

## Prerequisites

- **VKS Cluster** with `kubectl` and `helm` configured.
- **vSAN StorageClass** named `vsan-default-storage-policy` available in the cluster.
- **MinIO** deployed in the `minio` namespace (`demo-minio.minio.svc.cluster.local:9000`) with a bucket named `sensor-data`.
- **Apache NiFi** running and listening on port `8081` (`/sensors`), configured to forward events to `kafka.data-pipeline-demo.svc.cluster.local:9092` (topic: `sensor-events`).

---

## Deployment Steps

### 1. Create the Namespace
```bash
kubectl create namespace data-pipeline-demo
```

### 2. Deploy Apache Kafka (KRaft)
```bash
kubectl apply -f kafka-deploy.yaml
kubectl rollout status statefulset/kafka -n data-pipeline-demo
```

### 3. Deploy Apache Airflow
```bash
helm repo add apache-airflow https://apache.org
helm repo update

helm upgrade --install airflow apache-airflow/airflow \
  --namespace data-pipeline-demo \
  -f airflow/values.yaml
```

### 4. Load the Spark ETL Script & Airflow DAG
```bash
kubectl apply -f pipeline-script.yaml
```
*(If updating an existing deployment, restart the Airflow scheduler and webserver so `subPath` ConfigMap mounts reload immediately:)*
```bash
kubectl rollout restart deployment -n data-pipeline-demo -l component=scheduler
kubectl rollout restart deployment -n data-pipeline-demo -l component=webserver
```

### 5. Start the Sensor Simulator
```bash
kubectl apply -f sensor-simulator.yaml
kubectl logs -n data-pipeline-demo -l app=sensor-simulator -f
```

### 6. Deploy the Streamlit Dashboard
```bash
kubectl apply -f streamlit.yaml
kubectl get svc sensor-minio-dashboard -n data-pipeline-demo
```
Access the dashboard in your browser using the `EXTERNAL-IP` assigned to `sensor-minio-dashboard` on port `80` (and Airflow UI via its `LoadBalancer` service on port `8080`).

---

## Operations & Verification

- **Check PVC Disk Utilization:**
  ```bash
  kubectl exec -n data-pipeline-demo kafka-0 -- df -h /var/lib/kafka/data
  ```
- **Check Kafka Topic Offset Count:**
  ```bash
  kubectl exec -n data-pipeline-demo kafka-0 -- \
    /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic sensor-events
  ```
- **Monitor Ephemeral Spark Pods:**
  ```bash
  kubectl get pods -n data-pipeline-demo -w | grep spark-sensor-etl
  ```

> **Security Note:** Update placeholder credentials (`MINIO_SECRET_KEY`, `AIRFLOW` webserver password, and PostgreSQL credentials) via Kubernetes `Secrets` before exposing endpoints outside a lab environment.
