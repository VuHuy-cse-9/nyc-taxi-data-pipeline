#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
cluster=data-platform-cluster
context="k3d-$cluster"

if ! k3d cluster list -o json | python3 -c     'import json,sys; sys.exit(0 if any(c["name"] == sys.argv[1] for c in json.load(sys.stdin)) else 1)'     "$cluster"; then
    k3d cluster create "$cluster" --image rancher/k3s:v1.35.9-k3s1         --servers 1 --agents 0 --api-port 127.0.0.1:6443         --k3s-arg '--disable=traefik,servicelb@server:0'         --port '8080:32219@loadbalancer'         --registry-config helm/harbor-proxy/registries-k3d.yaml --wait --timeout 5m
else
    K3D_CLUSTER_NAME="$cluster" bash scripts/start-k3d-cluster.sh
fi

kubectl config use-context "$context"
kubectl wait --for=condition=Ready node --all --timeout=2m
kubectl get storageclass local-path
for namespace in nginx-ingress image-registry secret-management monitoring storage-ns     computing-ns orchestrator-ns message-queue-ns dashboard-ns feature-serving-ns jenkins; do
    kubectl create namespace "$namespace" --dry-run=client -o yaml | kubectl apply -f -
done
