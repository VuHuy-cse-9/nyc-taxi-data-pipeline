# Shared Harbor proxy for k3d

This chart deploys an optional TCP proxy as a Kubernetes NodePort Service. The
current k3d containerd mirror connects directly to Harbor through the Docker
network gateway at `172.18.0.1:5000`; it does not depend on the NodePort proxy.
The proxy remains available for other cluster clients that need a service
endpoint.

Install it before configuring the node registry mirror:

```bash
helm upgrade --install harbor-proxy ./helm/harbor-proxy \
  --namespace image-registry --create-namespace --wait
```

Copy `registries-k3d.yaml` to `/etc/rancher/k3s/registries.yaml` on every k3d
node and restart K3s on each node. The mirror endpoint uses the k3d Docker
network gateway `172.18.0.1`; update it if that bridge address changes.

This host's network DNS server does not answer UDP queries from containers.
Apply `coredns-custom.yaml` so CoreDNS forwards Docker Hub and image CDN DNS
queries to the host's TCP-capable LAN resolver. Update `192.168.2.253` if the
LAN resolver changes:

```bash
kubectl apply -f helm/harbor-proxy/coredns-custom.yaml
```

Kubernetes workloads should use image references under
`172.18.0.1:5000/nyc-data-platform/...` and attach an image pull secret for
that registry in each workload namespace. Containerd routes those pulls to
the host Harbor instance over the k3d bridge. Update image references, pull
Secrets, and the node registry configuration together if the bridge address
changes.
