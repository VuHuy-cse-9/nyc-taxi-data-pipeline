#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
if [[ "$(kubectl config current-context)" != k3d-data-platform-cluster ]]; then
    printf 'Select the k3d-data-platform-cluster context first.\n' >&2
    exit 1
fi

case "${1:-}" in
    ingress)
        kubectl apply --server-side -f helm/kube-prometheus-stack/charts/crds/crds
        kubectl wait --for=condition=Established crd/servicemonitors.monitoring.coreos.com             --timeout=2m
        helm upgrade --install nginx-ingress helm/ingress-nginx -n default             --set controller.service.type=NodePort             --set controller.service.nodePorts.http=32219             --wait --timeout 10m
        kubectl get ingressclass nginx
        kubectl get pods,svc -n nginx-ingress
        ;;
    harbor-proxy)
        : "${HARBOR_PROXY_HOST:?Set HARBOR_PROXY_HOST to the Harbor host reachable from k3d pods}"
        helm upgrade --install harbor-proxy helm/harbor-proxy -n image-registry             -f helm/harbor-proxy/values-k3d.yaml --set-string "harbor.host=$HARBOR_PROXY_HOST"             --wait --timeout 5m
        kubectl apply --server-side --field-manager=harbor-dns -f - <<'YAML'
apiVersion: v1
kind: ConfigMap
metadata:
  name: coredns-custom
  namespace: kube-system
data:
  harbor.override: |
    rewrite name exact harbor.code-repository.services.local harbor-proxy.image-registry.svc.cluster.local
YAML
        kubectl apply -f helm/harbor/harbor-ingress.yaml
        K3D_CLUSTER_NAME=data-platform-cluster bash scripts/configure-k3d-harbor.sh --hosts-only
        ;;
    infisical)
        bash helm/infisical/install-k3d.sh secret-management
        helm upgrade --install infisical-secrets-operator helm/infisical-secrets-operator             -n secret-management -f helm/infisical-secrets-operator/values-k3d.yaml             --set 'scopedNamespaces={monitoring,computing-ns,orchestrator-ns,message-queue-ns,feature-serving-ns,dashboard-ns,jenkins}'             --wait --timeout 10m
        kubectl wait --for=condition=Established             crd/infisicalstaticsecrets.secrets.infisical.com --timeout=2m
        ;;
    *)
        printf 'Usage: %s {ingress|harbor-proxy|infisical}\n' "$0" >&2
        exit 2
        ;;
esac
