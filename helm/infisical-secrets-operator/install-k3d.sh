#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${1:-secret-management}"
CHART_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -

helm upgrade --install infisical-secrets-operator "${CHART_DIR}" \
  --namespace "${NAMESPACE}" \
  --values "${CHART_DIR}/values-k3d.yaml" \
  --wait --timeout 10m

kubectl get pods -n "${NAMESPACE}"
kubectl get crd infisicalstaticsecrets.secrets.infisical.com
