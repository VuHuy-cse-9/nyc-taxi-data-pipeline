# Harbor proxy for k3d

Kubernetes workloads use
`harbor.code-repository.services.local:5000/nyc-data-platform/<image>:<tag>`.
The hostname points to the `harbor-proxy` ClusterIP Service in
`image-registry`. Its socat pod forwards traffic to Harbor's published
Docker Compose port. Harbor uses the request hostname for its token URL.

Install the proxy and register its hostname in CoreDNS:

```bash
helm upgrade --install harbor-proxy helm/harbor-proxy \
  -n image-registry --create-namespace \
  -f helm/harbor-proxy/values-k3d.yaml --wait
kubectl apply -f helm/harbor-proxy/coredns-custom.yaml
kubectl apply -f helm/harbor/harbor-ingress.yaml
```

The local profile reserves `10.43.64.70` for this Service. For a different
cluster, choose an available ClusterIP in its Service CIDR. The node setup
script reads the IP from Kubernetes. CoreDNS resolves the hostname through the
Service name. The ingress exposes the Harbor UI at
`http://harbor.localhost:8080` on this installation.

K3s uses node DNS and its registry configuration for image pulls. Install
the repository mirror configuration and hostname on each k3d node, then
restart the cluster. Merge any additional mirrors into the configuration
before running the script. The restart interrupts local workloads.

```bash
scripts/configure-k3d-harbor.sh
k3d cluster stop "${K3D_CLUSTER_NAME:-data-platform-cluster}"
scripts/start-k3d-cluster.sh
```

Set `HARBOR_K3D_REGISTRY=harbor.code-repository.services.local:5000` in the
root `.env`. Refresh workload pull Secrets from a valid Harbor pull Secret
in the Jenkins namespace:

```bash
set -a
source .env
set +a
scripts/update-harbor-pull-secrets.sh
```

If Harbor moves, change `harbor.host` in `values-k3d.yaml` and rerun the Helm
upgrade. The registry hostname, image references, and node mapping can stay
the same. The current proxy forwards plain HTTP to Harbor on port 5000.
