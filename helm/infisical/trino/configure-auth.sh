#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
bash "$script_dir/../configure-universal-auth.sh" computing-ns trino-infisical-auth
kubectl apply -f "$script_dir/infisical-resources.yaml" -f "$script_dir/minio-endpoint.yaml"
