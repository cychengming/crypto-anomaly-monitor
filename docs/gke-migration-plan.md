# Hybrid GKE Migration & Learning Plan

Step-by-step migration plan for deploying `crypto-anomaly-monitor` onto Google Kubernetes Engine (GKE) while staying within a **\$200 GCP free credit** budget. Each phase pairs concrete infrastructure steps with the GCP and Kubernetes concepts practiced.

> **Recommended prerequisite**: Complete **Stage 2** locally first (Flink checkpoints, `allowedLateness`, late-event side output, and recovery tests) so the first cloud deployment exercises real checkpoint recovery against Google Cloud Storage (GCS).

---

## Target "Hybrid GKE" Cost Profile

Always-on managed services such as Managed Service for Apache Kafka (~\$200–\$300+/mo), Memorystore for Redis (~\$35/mo), Cloud NAT + External Load Balancer (~\$50/mo), or a second GKE cluster (\$73/mo control plane) would exhaust \$200 quickly.

Instead, this plan runs **1× GKE Standard zonal cluster** (`\$0` control-plane fee for the first zonal cluster per billing account) with self-hosted stateful services on Persistent Disks and `kubectl port-forward` for UI access:

| Component | GCP Choice | Est. Cost |
| --- | --- | --- |
| **Kubernetes** | 1× GKE Standard zonal cluster (`asia-southeast1-a`, 2× `e2-standard-2` nodes or Spot VMs) | ~\$50–\$95/mo (~\$20–\$35/mo Spot) |
| **Flink** | Flink Kubernetes Operator (`flink:2.3.1-java21` Application Mode) | Included in GKE nodes |
| **Kafka** | Single-node KRaft `StatefulSet` (or Strimzi) on Persistent Disk | ~\$3–\$5/mo (disk) |
| **InfluxDB, Grafana, Redis** | `StatefulSet` / `Deployment` in GKE | Included in GKE nodes |
| **MySQL (Stage 3+)** | Cloud SQL `db-f1-micro` or MySQL `StatefulSet` | ~\$10/mo (or \$0 extra in GKE) |
| **Checkpoints & Savepoints** | Google Cloud Storage (`gs://<PROJECT>-flink-state`) | < \$1/mo |
| **Registry & Secrets** | Artifact Registry + Secret Manager | < \$1/mo |
| **UI Access** | `kubectl port-forward` (no Cloud LB / Cloud NAT) | \$0 |

---

## Phase 0: GCP Setup & Cost Guardrails

1. Create a dedicated GCP project and link the \$200 billing credit.
2. Set **Billing Budget Alerts** at **\$50, \$100, and \$150** before provisioning compute.
3. Use region **`asia-southeast1` (Singapore)**, zone **`asia-southeast1-a`**:
   - Avoids Binance US HTTP 451 geo-restrictions (`api.binance.com` / `stream.binance.com`).
   - Keeps low network latency to Binance market-data endpoints.
4. Enable required APIs:
   - `container.googleapis.com` (GKE)
   - `artifactregistry.googleapis.com` (Docker registry)
   - `storage.googleapis.com` (GCS)
   - `secretmanager.googleapis.com` (Secrets)
5. Create:
   - Artifact Registry Docker repository: `asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor`
   - GCS bucket in `asia-southeast1`: `gs://<PROJECT>-flink-state`

**Concepts learned**: GCP IAM, regional vs. zonal resources, FinOps budget alerts, and exchange geo-restrictions.

---

## Phase 1: Containerize All 4 Services

Multi-stage Dockerfiles are included in the repository for all 4 deployable services:

- [collector/Dockerfile](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/collector/Dockerfile): builds shaded `collector.jar` on `maven:3.9.9-eclipse-temurin-21` and runs on `eclipse-temurin:21-jre-alpine` as non-root `app` with `-XX:MaxRAMPercentage=75.0`.
- [flink-job/Dockerfile](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/flink-job/Dockerfile): builds `flink-job` with `-Pcluster` (`provided` Flink core scope), copies `/opt/flink/usrlib/flink-job.jar` into `flink:2.3.1-java21`, and enables `/opt/flink/plugins/gs-fs-hadoop/flink-gs-fs-hadoop-2.3.1.jar` for `gs://` checkpoint/savepoint storage.
- [rule-publisher/Dockerfile](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/rule-publisher/Dockerfile): builds shaded `rule-publisher.jar` on `maven:3.9.9-eclipse-temurin-21` and runs on `eclipse-temurin:21-jre-alpine` as non-root `app`.
- [risk-gateway/Dockerfile](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/risk-gateway/Dockerfile): builds shaded `risk-gateway.jar` (`--ha-state-store=redis --audit-store=kafka`), exposes port `8088`, and runs as non-root `app`.

Build, tag, and push to Artifact Registry:

```bash
gcloud auth configure-docker asia-southeast1-docker.pkg.dev

docker build -f collector/Dockerfile      -t asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/collector:v1 .
docker build -f flink-job/Dockerfile      -t asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/flink-job:v1 .
docker build -f rule-publisher/Dockerfile -t asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/rule-publisher:v1 .
docker build -f risk-gateway/Dockerfile   -t asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/risk-gateway:v1 .

docker push asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/collector:v1
docker push asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/flink-job:v1
docker push asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/rule-publisher:v1
docker push asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/risk-gateway:v1
```

**Concepts learned**: Multi-stage Docker builds, container-aware JVM memory (`MaxRAMPercentage`), Flink Application Mode (`/opt/flink/usrlib`), and Flink plugin classloader isolation (`/opt/flink/plugins`).

---

## Phase 2: Create the GKE Cluster & Workload Identity

1. Provision 1× GKE Standard zonal cluster in `asia-southeast1-a` with Workload Identity enabled (add `--spot` for ~60–70% compute savings):
   ```bash
   gcloud container clusters create crypto-monitor-gke \
     --zone asia-southeast1-a \
     --num-nodes 2 \
     --machine-type e2-standard-2 \
     --workload-pool=<PROJECT>.svc.id.goog \
     --spot
   ```
2. Fetch credentials and create the `crypto-monitor` namespace:
   ```bash
   gcloud container clusters get-credentials crypto-monitor-gke --zone asia-southeast1-a
   kubectl create namespace crypto-monitor
   ```
3. Bind a Kubernetes ServiceAccount (`flink-sa`) to a GCP ServiceAccount granted `roles/storage.objectAdmin` on `gs://<PROJECT>-flink-state` only (no static JSON key files).

**Concepts learned**: GKE zonal control plane pricing, Spot VM preemption tradeoffs, Kubernetes Namespaces, and **Workload Identity Federation**.

---

## Phase 3: Migrate Infrastructure Manifests ([infra/k8s/](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/infra/k8s/README.md))

All Kubernetes and Flink Kubernetes Operator manifests are committed under `infra/k8s/` (see [infra/k8s/README.md](file:///c:/Users/cyche/Documents/ChatGPT/crypto-anomaly-monitor/infra/k8s/README.md)):

| Manifest | Kubernetes Resource | Key Notes |
| --- | --- | --- |
| `00-namespace-sa.yaml`, `01-config-and-secrets.yaml` | `Namespace`, `ServiceAccount` (`flink-sa`), RBAC, `ConfigMap`, `Secret` | Workload Identity binding for GCS checkpoints + shared service env |
| `02-kafka.yaml` | Headless `Service`, `StatefulSet`, `10Gi` PVC, `Job` (`kafka-init`) | KRaft broker + all 7 topics (including `risk-audit`) |
| `03-redis.yaml`, `04-mysql.yaml` | `Service`, `StatefulSet`, PVCs (`2Gi`, `5Gi`) | Redis AOF + MySQL seeded from `01-schema.sql` ConfigMap |
| `05-influxdb.yaml`, `06-grafana.yaml` | `StatefulSet`, `Job` (`influxdb-init`), Grafana `Deployment` | Provisions `pipeline_health` & `portfolio_risk` buckets + all dashboards |
| `07-collector.yaml`, `08-rule-publisher.yaml`, `09-risk-gateway.yaml` | `Deployment`s + `risk-gateway` `Service` & `PodDisruptionBudget` | `replicas: 2` Active-Active `collector` and stateless `risk-gateway` |
| `10-flink-anomaly-job.yaml`, `11-flink-portfolio-risk-job.yaml` | `FlinkDeployment` CRDs | Kubernetes HA (`2` JobManagers) + GCS checkpoints for both jobs |

Keep all Services `ClusterIP` (no public LoadBalancer).

**Concepts learned**: `StatefulSet` vs. `Deployment`, `PersistentVolumeClaim` on GCE Persistent Disks, Cluster DNS, one-shot `Job`s, `ConfigMap`s, `Secret`s, and readiness/liveness probes.

---

## Phase 4: Deploy `collector` & `flink-job` (Flink Kubernetes Operator)

1. **Collector `Deployment` (Active-Active HA)**:
   - Image: `asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/collector:v1`
   - `replicas: 2` — Flink's `AggTradeDeduplicationFunction` deduplicates by `aggTradeId` per symbol so two active collectors provide A/B feed redundancy without double-counting volume or trade count.
   - Env: `KAFKA_BOOTSTRAP_SERVERS=kafka:29092`, `BINANCE_SYMBOLS=BTCUSDT,ETHUSDT` (no proxy needed in `asia-southeast1`).
2. **Risk Gateway `Deployment` (Stateless Active-Active HA)**:
   - Run `replicas: 2+` with `--ha-state-store=redis` (atomic Redis Lua OMS reservation/fill/cancel + async batched MySQL audit store) behind a standard ClusterIP `Service`.
3. **Install Flink Kubernetes Operator** via Helm into `flink-operator` namespace.
4. **Apply `FlinkDeployment` CRD**:
   - `image`: `asia-southeast1-docker.pkg.dev/<PROJECT>/crypto-monitor/flink-job:v1`
   - `serviceAccount: flink-sa`
   - `jobManager.replicas: 2` (Kubernetes HA leader election via ConfigMaps/Leases)
   - `flinkConfiguration`:
     - `state.checkpoints.dir: gs://<PROJECT>-flink-state/checkpoints`
     - `state.savepoints.dir: gs://<PROJECT>-flink-state/savepoints`
     - `high-availability.type: kubernetes`
     - `high-availability.storageDir: gs://<PROJECT>-flink-state/ha`
   - `job.jarURI: local:///opt/flink/usrlib/flink-job.jar`
   - `args`: `--kafka-bootstrap=kafka:29092`, `--starting-offsets=committed-latest`, `--influx-url=http://influxdb:8086`, `--influx-token=$(INFLUXDB_TOKEN)`.

See [docs/ha-architecture.md](ha-architecture.md) for the full service-level HA design.

**Concepts learned**: Kubernetes Operators & CRDs, Flink Native Kubernetes HA, and GCS-backed incremental checkpointing.

---

## Phase 5: Automated CI/CD Pipeline (GitHub Actions) & FinOps

Instead of running Docker builds, `gcloud`, and `helm` locally, you can run a one-time Cloud Shell bootstrap and let GitHub Actions deploy via keyless OIDC Workload Identity:

- [infra/k8s/bootstrap-gke.sh](../infra/k8s/bootstrap-gke.sh): one-time GCP Cloud Shell setup for Artifact Registry, GCS bucket, Spot GKE cluster, `flink-sa` Workload Identity, `cert-manager` + Flink Kubernetes Operator, and GitHub OIDC (`github-pool` / `github-provider`).
- [.github/workflows/ci.yml](../.github/workflows/ci.yml): runs `mvn -B test` and validates K8s/workflow YAML on every push & PR.
- [.github/workflows/deploy-gke.yml](../.github/workflows/deploy-gke.yml): builds & pushes all 4 images (`collector`, `flink-job`, `rule-publisher`, `risk-gateway`), syncs ConfigMaps/Secrets, and deploys `infra/k8s/00..11`.
- [.github/workflows/gke-power.yml](../.github/workflows/gke-power.yml): 1-click cluster scale-to-zero (`stop` -> `0` nodes, `start` -> `2` nodes).

### Access UIs, Verify Checkpoints & Fault-Injection

1. **Access UIs privately** (`$0` networking overhead):
   ```bash
   kubectl -n crypto-monitor port-forward svc/grafana 3000:3000
   kubectl -n crypto-monitor port-forward svc/crypto-anomaly-monitor-rest 8081:8081
   ```
2. **Verify GCS checkpoints**: confirm `_metadata` and checkpoint state files appear in `gs://<PROJECT>-flink-state/checkpoints/`.
3. **Fault-injection drill**:
   ```bash
   kubectl -n crypto-monitor delete pod -l component=taskmanager
   ```
   Observe the operator recreate the TaskManager pod, restore from GCS checkpoint, and resume Kafka consumption without losing windows.
4. **Pause compute between sessions** (preserves disks, GCS state, and cluster config while dropping node compute cost to `\$0`):
   ```bash
   gcloud container clusters resize crypto-monitor-gke --zone asia-southeast1-a --num-nodes=0
   # Resume later:
   gcloud container clusters resize crypto-monitor-gke --zone asia-southeast1-a --num-nodes=2
   ```
