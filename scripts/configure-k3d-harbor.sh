#!/usr/bin/env bash
set -Eeuo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
context="k3d-${K3D_CLUSTER_NAME:-data-platform-cluster}"
registry_host=harbor.code-repository.services.local
hosts_only=false
if [[ ${1:-} == --hosts-only ]]; then
    hosts_only=true
fi

proxy_ip="$(kubectl --context "$context" -n image-registry get service harbor-proxy \
    -o jsonpath='{.spec.clusterIP}')"
nodes="$(kubectl --context "$context" get nodes \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')"
: "${proxy_ip:?Harbor proxy Service needs a ClusterIP}"
: "${nodes:?The k3d cluster has no nodes}"

while read -r node; do
    docker exec "$node" sh -eu -c '
        ip=$1
        hostname=$2
        awk -v hostname="$hostname" '\''
            $NF != hostname || $1 ~ /^#/ { print }
        '\'' /etc/hosts > /tmp/harbor-node-hosts
        printf "%s %s\n" "$ip" "$hostname" >> /tmp/harbor-node-hosts
        cat /tmp/harbor-node-hosts > /etc/hosts
        rm /tmp/harbor-node-hosts
    ' sh "$proxy_ip" "$registry_host"
    if "$hosts_only"; then
        continue
    fi
    docker exec "$node" sh -eu -c '
        conf=/etc/rancher/k3s/registries.yaml
        if [ -f "$conf" ] && [ ! -f "$conf.before-harbor-proxy" ]; then
            cp "$conf" "$conf.before-harbor-proxy"
        fi
    '
    docker cp "$repo_root/helm/harbor-proxy/registries-k3d.yaml" \
        "$node:/etc/rancher/k3s/registries.yaml"
done <<< "$nodes"
