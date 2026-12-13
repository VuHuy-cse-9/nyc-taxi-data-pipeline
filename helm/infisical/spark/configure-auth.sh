#!/usr/bin/env bash
set -euo pipefail

NAMESPACE="${1:-computing-ns}"
CLIENT_ID="${INFISICAL_CLIENT_ID:-}"
if [[ -z "${CLIENT_ID}" ]]; then
  read -r -p 'Infisical Universal Auth client ID: ' CLIENT_ID
fi
read -r -s -p 'Infisical Universal Auth client secret: ' CLIENT_SECRET
printf '\n'

if [[ -z "${CLIENT_ID}" || -z "${CLIENT_SECRET}" ]]; then
  echo "Both Universal Auth credentials are required." >&2
  exit 1
fi

kubectl create secret generic infisical-minio-auth -n "${NAMESPACE}" \
  --from-literal=clientId="${CLIENT_ID}" \
  --from-literal=clientSecret="${CLIENT_SECRET}" \
  --dry-run=client -o yaml | kubectl apply -f -

unset CLIENT_ID CLIENT_SECRET
