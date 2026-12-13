#!/usr/bin/env bash
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
namespace=${1:-data-platform}
pull_secret_namespace=${HARBOR_PULL_SECRET_NAMESPACE:-feature-store}
set -a
# shellcheck disable=SC1091
source "$repo_root/.env"
set +a
registry_host=${HARBOR_REGISTRY_HOST:-${HARBOR_K3D_REGISTRY:-harbor.code-repository.services.local:5000}}

: "${METADATA_DB:?Set METADATA_DB in .env}"
: "${METADATA_USER:?Set METADATA_USER in .env}"
: "${METADATA_PASSWORD:?Set METADATA_PASSWORD in .env}"
: "${MINIO_ACCESS_KEY:?Set MINIO_ACCESS_KEY in .env}"
: "${MINIO_SECRET_KEY:?Set MINIO_SECRET_KEY in .env}"

kubectl create namespace "$namespace" --dry-run=client -o yaml | kubectl apply -f -
kubectl -n "$namespace" create secret generic hive-metastore-auth \
  --from-literal=METADATA_DB="$METADATA_DB" \
  --from-literal=METADATA_USER="$METADATA_USER" \
  --from-literal=METADATA_PASSWORD="$METADATA_PASSWORD" \
  --from-literal=MINIO_ACCESS_KEY="$MINIO_ACCESS_KEY" \
  --from-literal=MINIO_SECRET_KEY="$MINIO_SECRET_KEY" \
  --dry-run=client -o yaml | kubectl apply -f -

kubectl get secret harbor-image-pull -n "$pull_secret_namespace" -o json | \
  python -c 'import base64,json,sys; s=json.load(sys.stdin); c=json.loads(base64.b64decode(s["data"][".dockerconfigjson"])); e=next(iter(c["auths"].values())); s["data"]={".dockerconfigjson":base64.b64encode(json.dumps({"auths":{sys.argv[2]:e}}).encode()).decode()}; s["metadata"]={"name":"harbor-image-pull","namespace":sys.argv[1]}; print(json.dumps(s))' \
  "$namespace" "$registry_host" | kubectl apply -f -
