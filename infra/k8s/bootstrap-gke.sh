#!/usr/bin/env bash
# One-time GKE & GitHub Actions OIDC bootstrap script.
# Run inside GCP Cloud Shell (which already has gcloud, kubectl, and helm installed):
#   chmod +x infra/k8s/bootstrap-gke.sh
#   PROJECT_ID="your-gcp-project-id" GITHUB_REPO="cychengming/crypto-anomaly-monitor" ./infra/k8s/bootstrap-gke.sh
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
if [ -z "$PROJECT_ID" ] || [ "$PROJECT_ID" = "(unset)" ]; then
  echo "ERROR: Set PROJECT_ID=<your-gcp-project-id> before running this script."
  exit 1
fi

GITHUB_REPO="${GITHUB_REPO:-cychengming/crypto-anomaly-monitor}"
REGION="${REGION:-asia-southeast1}"
ZONE="${ZONE:-asia-southeast1-a}"
CLUSTER_NAME="${CLUSTER_NAME:-crypto-monitor-gke}"
BUCKET_NAME="${BUCKET_NAME:-${PROJECT_ID}-flink-state}"
AR_REPO="${AR_REPO:-crypto-monitor}"
SPOT_FLAG="${SPOT_FLAG:---spot}"

echo "=== Bootstrapping crypto-anomaly-monitor on GCP ==="
echo "PROJECT_ID   : $PROJECT_ID"
echo "GITHUB_REPO  : $GITHUB_REPO"
echo "REGION/ZONE  : $REGION / $ZONE"
echo "CLUSTER_NAME : $CLUSTER_NAME ($SPOT_FLAG)"
echo "GCS BUCKET   : gs://$BUCKET_NAME"

gcloud config set project "$PROJECT_ID"

echo "[1/7] Enabling required GCP APIs..."
gcloud services enable \
  container.googleapis.com \
  artifactregistry.googleapis.com \
  storage.googleapis.com \
  iam.googleapis.com \
  iamcredentials.googleapis.com \
  sts.googleapis.com

echo "[2/7] Creating Artifact Registry repo and GCS Flink state bucket..."
if ! gcloud artifacts repositories describe "$AR_REPO" --location="$REGION" >/dev/null 2>&1; then
  gcloud artifacts repositories create "$AR_REPO" \
    --repository-format=docker \
    --location="$REGION" \
    --description="Docker images for crypto-anomaly-monitor"
fi

PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
gcloud artifacts repositories add-iam-policy-binding "$AR_REPO" \
  --location="$REGION" \
  --member="serviceAccount:${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" \
  --role="roles/artifactregistry.reader" >/dev/null

if ! gcloud storage buckets describe "gs://${BUCKET_NAME}" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUCKET_NAME}" \
    --location="$REGION" \
    --uniform-bucket-level-access
fi

echo "[3/7] Creating GKE Standard zonal cluster..."
if ! gcloud container clusters describe "$CLUSTER_NAME" --zone="$ZONE" >/dev/null 2>&1; then
  gcloud container clusters create "$CLUSTER_NAME" \
    --zone="$ZONE" \
    --num-nodes=2 \
    --machine-type=e2-standard-4 \
    --disk-size=50 \
    --disk-type=pd-standard \
    --workload-pool="${PROJECT_ID}.svc.id.goog" \
    $SPOT_FLAG
fi

gcloud container clusters get-credentials "$CLUSTER_NAME" --zone="$ZONE"

echo "[4/7] Configuring Flink GCS Workload Identity (flink-sa)..."
FLINK_SA_EMAIL="flink-sa@${PROJECT_ID}.iam.gserviceaccount.com"
if ! gcloud iam service-accounts describe "$FLINK_SA_EMAIL" >/dev/null 2>&1; then
  gcloud iam service-accounts create flink-sa \
    --display-name="Flink GCS Checkpoint Service Account"
fi

gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --member="serviceAccount:${FLINK_SA_EMAIL}" \
  --role="roles/storage.objectAdmin" >/dev/null

gcloud iam service-accounts add-iam-policy-binding "$FLINK_SA_EMAIL" \
  --role="roles/iam.workloadIdentityUser" \
  --member="serviceAccount:${PROJECT_ID}.svc.id.goog[crypto-monitor/flink-sa]" >/dev/null

echo "[5/7] Installing cert-manager and Flink Kubernetes Operator via Helm..."
FLINK_OP_DIR="$(curl -s https://downloads.apache.org/flink/ | grep -oE 'flink-kubernetes-operator-[0-9]+\.[0-9]+\.[0-9]+' | sort -V | tail -n 1)"
helm repo add jetstack https://charts.jetstack.io --force-update
helm repo add flink-operator-repo "https://downloads.apache.org/flink/${FLINK_OP_DIR}/" --force-update
helm repo update

helm upgrade --install cert-manager jetstack/cert-manager \
  --namespace cert-manager --create-namespace \
  --set crds.enabled=true \
  --wait

helm upgrade --install flink-kubernetes-operator flink-operator-repo/flink-kubernetes-operator \
  --namespace flink-operator --create-namespace \
  --wait

echo "[6/7] Configuring GitHub Actions OIDC Workload Identity Federation..."
POOL_ID="github-pool"
PROVIDER_ID="github-provider"
DEPLOY_SA_EMAIL="github-deployer@${PROJECT_ID}.iam.gserviceaccount.com"

if ! gcloud iam workload-identity-pools describe "$POOL_ID" --location="global" >/dev/null 2>&1; then
  gcloud iam workload-identity-pools create "$POOL_ID" \
    --location="global" \
    --display-name="GitHub Actions Pool"
fi

if ! gcloud iam workload-identity-pools providers describe "$PROVIDER_ID" \
    --location="global" --workload-identity-pool="$POOL_ID" >/dev/null 2>&1; then
  gcloud iam workload-identity-pools providers create-oidc "$PROVIDER_ID" \
    --location="global" \
    --workload-identity-pool="$POOL_ID" \
    --display-name="GitHub Actions Provider" \
    --issuer-uri="https://token.actions.githubusercontent.com" \
    --attribute-mapping="google.subject=assertion.sub,attribute.actor=assertion.actor,attribute.repository=assertion.repository,attribute.repository_owner=assertion.repository_owner" \
    --attribute-condition="assertion.repository=='${GITHUB_REPO}'"
fi

if ! gcloud iam service-accounts describe "$DEPLOY_SA_EMAIL" >/dev/null 2>&1; then
  gcloud iam service-accounts create github-deployer \
    --display-name="GitHub Actions GKE Deployer"
fi

for ROLE in roles/artifactregistry.writer roles/container.admin; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="serviceAccount:${DEPLOY_SA_EMAIL}" \
    --role="$ROLE" >/dev/null
done

PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
gcloud iam service-accounts add-iam-policy-binding "$DEPLOY_SA_EMAIL" \
  --role="roles/iam.workloadIdentityUser" \
  --member="principalSet://iam.googleapis.com/projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${POOL_ID}/attribute.repository/${GITHUB_REPO}" >/dev/null

echo "[7/7] Done! Add these values in GitHub -> Settings -> Secrets and variables -> Actions:"
echo ""
echo "--- REPOSITORY VARIABLES ---"
echo "GCP_PROJECT_ID : $PROJECT_ID"
echo "GCP_REGION     : $REGION"
echo "GCP_ZONE       : $ZONE"
echo "GKE_CLUSTER    : $CLUSTER_NAME"
echo ""
echo "--- REPOSITORY SECRETS ---"
echo "GCP_WORKLOAD_IDENTITY_PROVIDER : projects/${PROJECT_NUMBER}/locations/global/workloadIdentityPools/${POOL_ID}/providers/${PROVIDER_ID}"
echo "GCP_SERVICE_ACCOUNT            : ${DEPLOY_SA_EMAIL}"
echo "MYSQL_PASSWORD                 : <your-mysql-password>"
echo "MYSQL_ROOT_PASSWORD            : <your-mysql-root-password>"
echo "INFLUXDB_TOKEN                 : <your-influxdb-token>"
echo "INFLUXDB_ADMIN_PASSWORD        : <your-influxdb-admin-password>"
echo "GRAFANA_ADMIN_PASSWORD         : <your-grafana-admin-password>"
