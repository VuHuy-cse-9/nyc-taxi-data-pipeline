#!/usr/bin/env bash
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
namespace=${1:-superset}
set -a
# shellcheck disable=SC1091
source "$repo_root/src/development/dashboard/.env.runtime"
# shellcheck disable=SC1091
source "$repo_root/.env"
set +a

: "${SUPERSET_SECRET_KEY:?Set SUPERSET_SECRET_KEY in src/development/dashboard/.env.runtime}"
: "${SUPERSET_ADMIN_USERNAME:?Set SUPERSET_ADMIN_USERNAME in src/development/dashboard/.env.runtime}"
: "${SUPERSET_ADMIN_PASSWORD:?Set SUPERSET_ADMIN_PASSWORD in src/development/dashboard/.env.runtime}"
: "${SUPERSET_METADATA_DB_PASSWORD:?Set SUPERSET_METADATA_DB_PASSWORD in src/development/dashboard/.env.runtime}"
: "${DATAMART_DB:?Set DATAMART_DB in .env}"
: "${DATAMART_USER:?Set DATAMART_USER in .env}"
: "${DATAMART_PASSWORD:?Set DATAMART_PASSWORD in .env}"
case "$SUPERSET_SECRET_KEY$SUPERSET_ADMIN_PASSWORD$SUPERSET_METADATA_DB_PASSWORD" in
  *replace-with*) echo "Replace placeholder credentials before creating Kubernetes secrets." >&2; exit 1 ;;
esac

kubectl create namespace "$namespace" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$namespace" create secret generic superset-env \
  --from-literal=SUPERSET_SECRET_KEY="$SUPERSET_SECRET_KEY" \
  --from-literal=SUPERSET_ADMIN_USERNAME="$SUPERSET_ADMIN_USERNAME" \
  --from-literal=SUPERSET_ADMIN_PASSWORD="$SUPERSET_ADMIN_PASSWORD" \
  --from-literal=SUPERSET_METADATA_DB_USER=superset \
  --from-literal=SUPERSET_METADATA_DB_PASSWORD="$SUPERSET_METADATA_DB_PASSWORD" \
  --from-literal=SUPERSET_METADATA_DB_HOST=superset-postgresql \
  --from-literal=SUPERSET_METADATA_DB_PORT=5432 \
  --from-literal=SUPERSET_METADATA_DB_NAME=superset \
  --from-literal=DB_HOST=superset-postgresql \
  --from-literal=DB_PORT=5432 \
  --from-literal=DB_USER=superset \
  --from-literal=DB_PASS="$SUPERSET_METADATA_DB_PASSWORD" \
  --from-literal=DB_NAME=superset \
  --from-literal=DATAMART_USER="$DATAMART_USER" \
  --from-literal=DATAMART_PASSWORD="$DATAMART_PASSWORD" \
  --from-literal=DATAMART_DB="$DATAMART_DB" \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$namespace" create secret generic superset-db-auth \
  --from-literal=password="$SUPERSET_METADATA_DB_PASSWORD" \
  --from-literal=postgres-password="$SUPERSET_METADATA_DB_PASSWORD" \
  --dry-run=client -o yaml | kubectl apply -f -
