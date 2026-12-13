#!/usr/bin/env bash
set -Eeuo pipefail

CLUSTER_NAME="${K3D_CLUSTER_NAME:-data-platform-cluster}"
CONTEXT="k3d-${CLUSTER_NAME}"

for command in k3d kubectl python3; do
    if ! command -v "${command}" >/dev/null 2>&1; then
        printf 'Required command not found: %s\n' "${command}" >&2
        exit 2
    fi
done

if ! k3d cluster list -o json | python3 -c \
    'import json,sys; sys.exit(0 if any(c.get("name") == sys.argv[1] for c in json.load(sys.stdin)) else 1)' \
    "${CLUSTER_NAME}"; then
    printf 'k3d cluster %s does not exist; create it before starting it.\n' "${CLUSTER_NAME}" >&2
    exit 1
fi

k3d cluster start --wait --timeout 2m "${CLUSTER_NAME}"
kubectl config use-context "${CONTEXT}"
proxy_type="$(kubectl -n image-registry get service harbor-proxy --ignore-not-found \
    -o jsonpath='{.spec.type}')"
if [[ "$proxy_type" == ClusterIP ]]; then
    "$(dirname -- "${BASH_SOURCE[0]}")/configure-k3d-harbor.sh" --hosts-only
fi
kubectl wait --for=condition=Ready node --all --timeout=2m
kubectl get nodes
