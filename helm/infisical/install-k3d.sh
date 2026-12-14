#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${1:-secret-management}"
RELEASE="infisical"
CHART_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${CHART_DIR}/../.." && pwd)"

kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -

if ! kubectl get secret infisical-runtime -n "${NAMESPACE}" >/dev/null 2>&1; then
  kubectl create secret generic infisical-runtime -n "${NAMESPACE}" \
    --from-literal=ENCRYPTION_KEY="$(openssl rand -hex 16)" \
    --from-literal=AUTH_SECRET="$(openssl rand -hex 32)" \
    --from-literal=INSTANCE_SETUP_TOKEN="$(openssl rand -hex 12)" \
    --from-literal=SITE_URL="http://infisical.localhost:8080"
fi

if ! kubectl get secret infisical-postgresql-auth -n "${NAMESPACE}" >/dev/null 2>&1; then
  DB_PASSWORD="$(openssl rand -hex 24)"
  kubectl create secret generic infisical-postgresql-auth -n "${NAMESPACE}" \
    --from-literal=postgres-password="${DB_PASSWORD}" \
    --from-literal=password="${DB_PASSWORD}" \
    --from-literal=connection-uri="postgresql://infisical:${DB_PASSWORD}@infisical-postgresql:5432/infisical"
  unset DB_PASSWORD
fi

if ! kubectl get secret infisical-redis-auth -n "${NAMESPACE}" >/dev/null 2>&1; then
  REDIS_PASSWORD="$(openssl rand -hex 24)"
  kubectl create secret generic infisical-redis-auth -n "${NAMESPACE}" \
    --from-literal=redis-password="${REDIS_PASSWORD}" \
    --from-literal=redis-url="redis://default:${REDIS_PASSWORD}@infisical-redis-master:6379"
  unset REDIS_PASSWORD
fi

helm upgrade --install "${RELEASE}" "${CHART_DIR}" \
  --namespace "${NAMESPACE}" \
  --values "${CHART_DIR}/values-k3d.yaml" \
  --wait --timeout 15m

kubectl get pods,svc,ingress,pvc -n "${NAMESPACE}"

echo "Infisical is available at http://infisical.localhost:8080"
echo "Complete the initial owner signup using the setup token stored in ${NAMESPACE}/infisical-runtime."
