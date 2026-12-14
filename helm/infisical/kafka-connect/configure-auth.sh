#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
bash "$script_dir/../configure-universal-auth.sh" message-queue-ns connect-infisical-auth
kubectl apply -f "$script_dir/infisical-resources.yaml" -f "$script_dir/datamart-resources.yaml"
