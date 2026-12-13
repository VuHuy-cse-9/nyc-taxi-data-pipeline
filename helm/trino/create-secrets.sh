#!/usr/bin/env bash
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
namespace=${1:-computing-ns}
set -a
# shellcheck disable=SC1091
source "$repo_root/.env"
set +a

: "${MINIO_ACCESS_KEY:?Set MINIO_ACCESS_KEY in .env}"
: "${MINIO_SECRET_KEY:?Set MINIO_SECRET_KEY in .env}"
: "${DATAMART_DB:?Set DATAMART_DB in .env}"
: "${DATAMART_USER:?Set DATAMART_USER in .env}"
: "${DATAMART_PASSWORD:?Set DATAMART_PASSWORD in .env}"

kubectl create namespace "$namespace" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$namespace" create secret generic trino-catalog-credentials \
  --from-literal=MINIO_ACCESS_KEY="$MINIO_ACCESS_KEY" \
  --from-literal=MINIO_SECRET_KEY="$MINIO_SECRET_KEY" \
  --from-literal=DATAMART_DB="$DATAMART_DB" \
  --from-literal=DATAMART_USER="$DATAMART_USER" \
  --from-literal=DATAMART_PASSWORD="$DATAMART_PASSWORD" \
  --dry-run=client -o yaml | kubectl apply -f -
