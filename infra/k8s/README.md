# GKE Kubernetes Manifests (`infra/k8s/`)

This directory contains the Kubernetes & Flink Kubernetes Operator manifests for running `crypto-anomaly-monitor` (Stages 0–6 + HA hardening) on Google Kubernetes Engine (`asia-southeast1-a`).

> Replace `<PROJECT>` in `00-namespace-sa.yaml`, `07-collector.yaml`, `08-rule-publisher.yaml`, `09-risk-gateway.yaml`, `10-flink-anomaly-job.yaml`, and `11-flink-portfolio-risk-job.yaml` with your GCP project ID before applying manually (or use the **Deploy to GKE** GitHub Actions workflow which substitutes it automatically).

---

## Option 1 (Recommended): GitHub Actions CI/CD + GCP Cloud Shell

You do **not** need `gcloud` or `helm` installed on your local Windows PC:

1. Open **GCP Cloud Shell** in your GCP Console browser, clone/pull the repo, and run the one-time bootstrap script:
   ```bash
   chmod +x infra/k8s/bootstrap-gke.sh
   PROJECT_ID="your-gcp-project-id" GITHUB_REPO="cychengming/crypto-anomaly-monitor" ./infra/k8s/bootstrap-gke.sh
   ```
   This enables GCP APIs, creates the GCS state bucket, Artifact Registry, Spot GKE cluster, Workload Identity (`flink-sa` + GitHub OIDC `github-deployer`), `cert-manager`, and Flink Kubernetes Operator, and prints the exact variables & secrets to paste into GitHub.
2. Add the printed Variables & Secrets under **GitHub -> Settings -> Secrets and variables -> Actions**.
3. Run the workflows from the GitHub **Actions** tab:
   - [ci.yml](../../.github/workflows/ci.yml): automatically runs `mvn -B test` and validates Kubernetes/workflow YAML on every push & PR.
   - [deploy-gke.yml](../../.github/workflows/deploy-gke.yml): builds & pushes all 4 Docker images and deploys `00..12` to GKE (manually via **Run workflow**, or on tags `v*`).
   - [gke-power.yml](../../.github/workflows/gke-power.yml): 1-click **stop** (cleans up PDBs + optional Ingress and scales all node pools to `0` = `$0` compute) and **start** (`node_count`, targeting an optional `node_pool` or auto-selecting when 1 pool exists).

---

## Option 2: Manual Deployment

## 1. Build & Push All 4 Container Images

Run from the repository root:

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

---

## 2. Create Namespace, Provisioned ConfigMaps & Base Secrets

```bash
kubectl apply -f infra/k8s/00-namespace-sa.yaml
kubectl apply -f infra/k8s/01-config-and-secrets.yaml

# Package SQL schema & Grafana provisioning files as ConfigMaps
kubectl -n crypto-monitor create configmap mysql-init-sql \
  --from-file=01-schema.sql=infra/mysql/init/01-schema.sql \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n crypto-monitor create configmap grafana-datasources \
  --from-file=infra/grafana/provisioning/datasources/ \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n crypto-monitor create configmap grafana-dashboards-config \
  --from-file=infra/grafana/provisioning/dashboards/dashboards.yml \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl -n crypto-monitor create configmap grafana-dashboards-json \
  --from-file=infra/grafana/provisioning/dashboards/json/ \
  --dry-run=client -o yaml | kubectl apply -f -
```

---

## 3. Deploy Data Tier, Application Services & Flink Jobs

```bash
# Data & observability tier
kubectl apply -f infra/k8s/02-kafka.yaml
kubectl apply -f infra/k8s/03-redis.yaml
kubectl apply -f infra/k8s/04-mysql.yaml
kubectl apply -f infra/k8s/05-influxdb.yaml
kubectl apply -f infra/k8s/06-grafana.yaml

# Wait for topic & bucket bootstrap Jobs
kubectl -n crypto-monitor wait --for=condition=complete job/kafka-init --timeout=180s
kubectl -n crypto-monitor wait --for=condition=complete job/influxdb-init --timeout=180s

# Application tier (2 Active-Active collectors, rule-publisher, 2 Active-Active risk-gateways)
kubectl apply -f infra/k8s/07-collector.yaml
kubectl apply -f infra/k8s/08-rule-publisher.yaml
kubectl apply -f infra/k8s/09-risk-gateway.yaml

# Install Flink Kubernetes Operator (once per cluster)
helm repo add flink-operator-repo https://downloads.apache.org/flink/flink-kubernetes-operator-1.10.0/
helm install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator \
  --namespace flink-operator --create-namespace

# Flink HA deployments (Kubernetes HA JobManagers + GCS state backend)
kubectl apply -f infra/k8s/10-flink-anomaly-job.yaml
kubectl apply -f infra/k8s/11-flink-portfolio-risk-job.yaml

# External GKE HTTP Ingress (exposes Grafana on / and Risk Gateway on /api/v1)
kubectl apply -f infra/k8s/12-ingress.yaml
```

---

## 4. Access UIs & Run HA Chaos Drills

```bash
# Public HTTP Ingress URL (takes ~3-5 min to provision GCE ALB after first apply)
kubectl -n crypto-monitor get ingress crypto-monitor-ingress
```

> **Cost & Security Note (`12-ingress.yaml`)**: A GKE external HTTP Load Balancer bills forwarding-rule charges (~**$0.60/day** / **~$18/month** while `crypto-monitor-ingress` exists — delete it with `kubectl -n crypto-monitor delete ingress crypto-monitor-ingress` when finished). Because Grafana becomes publicly reachable on port 80, set a strong `GRAFANA_ADMIN_PASSWORD` secret in GitHub Actions (or update `crypto-monitor-secrets`) instead of keeping the default dev password.

```bash
# Or private port-forward access from local workstation ($0 Cloud LB cost)
kubectl -n crypto-monitor port-forward svc/grafana 3000:3000
kubectl -n crypto-monitor port-forward svc/risk-gateway 8088:8088

# HA Drill 1: Kill one collector pod — second pod maintains zero-gap ingestion; Flink deduplicates aggTradeId
kubectl -n crypto-monitor delete pod -l app=collector --wait=false

# HA Drill 2: Kill one risk-gateway pod mid-order — second pod fills pending orders from Redis Lua state
kubectl -n crypto-monitor delete pod -l app=risk-gateway --wait=false

# HA Drill 3: Kill Flink TaskManager — Operator restores from GCS checkpoints cleanly
kubectl -n crypto-monitor delete pod -l component=taskmanager

# HA Drill 4: Kill a Kafka broker pod — 3-broker KRaft cluster (RF=3, min.insync.replicas=2) elects a new leader with zero data loss
kubectl -n crypto-monitor delete pod kafka-0 --wait=false
```

> **Kafka `StatefulSet` Migration / StorageClass Note**: `StatefulSet.spec.volumeClaimTemplates` is immutable, and switching `storageClassName` (e.g., to `standard` `pd-standard` on our single-zone `asia-southeast1-a` cluster when `standard-rwo` hits `ZONE_RESOURCE_POOL_EXHAUSTED`) or upgrading from the old 1-broker `kafka-0` requires deleting the Kafka `StatefulSet` and its PVCs once before re-applying `02-kafka.yaml`:
> ```bash
> kubectl -n crypto-monitor delete job kafka-init --ignore-not-found
> kubectl -n crypto-monitor delete statefulset kafka --ignore-not-found
> kubectl -n crypto-monitor delete pvc -l app=kafka --ignore-not-found
> ```
