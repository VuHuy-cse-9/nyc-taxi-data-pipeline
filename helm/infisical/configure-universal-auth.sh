#!/usr/bin/env bash
set -euo pipefail

if (( $# != 2 )); then
  printf 'Usage: %s NAMESPACE SECRET_NAME\n' "$0" >&2
  exit 2
fi
namespace=$1
secret_name=$2
if [[ ! "$namespace" =~ ^[a-z0-9][a-z0-9-]*$ || ! "$secret_name" =~ ^[a-z0-9][a-z0-9.-]*$ ]]; then
  printf 'Invalid Kubernetes namespace or Secret name.\n' >&2
  exit 2
fi

client_id=${INFISICAL_CLIENT_ID:-}
if [[ -z "$client_id" ]]; then
  read -r -p 'Infisical Universal Auth client ID: ' client_id
fi
read -r -s -p 'Infisical Universal Auth client secret: ' client_secret
printf '\n'
if [[ -z "$client_id" || -z "$client_secret" ]]; then
  printf 'Both Universal Auth credentials are required.\n' >&2
  exit 1
fi

# Send the Secret manifest over stdin so its values stay out of command arguments.
{
  printf 'apiVersion: v1\nkind: Secret\nmetadata:\n  name: %s\n  namespace: %s\ntype: Opaque\ndata:\n' \
    "$secret_name" "$namespace"
  printf '  clientId: "%s"\n' "$(printf '%s' "$client_id" | base64 | tr -d '\n')"
  printf '  clientSecret: "%s"\n' "$(printf '%s' "$client_secret" | base64 | tr -d '\n')"
} | kubectl apply --server-side --field-manager=infisical-universal-auth -f -
unset client_id client_secret
