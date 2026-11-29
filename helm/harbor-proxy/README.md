# Shared Harbor proxy for k3d

This chart deploys a reusable TCP proxy as a Kubernetes NodePort Service. It
forwards registry traffic to Harbor on the Docker host's LAN IP. k3s/containerd
uses the NodePort as its mirror endpoint, so Kubernetes can pull Harbor images
before application pods start. The Jenkins build agent uses the same host LAN
IP directly when pushing images.

Install it before configuring the node registry mirror:

```bash
helm upgrade --install harbor-proxy ./helm/harbor-proxy \
  --namespace registry --create-namespace --wait
```

Copy `registries-k3d.yaml` to `/etc/rancher/k3s/registries.yaml` on every k3d
node and restart K3s on each node. The mirror endpoint uses the current server
node address `172.18.0.2` and NodePort `30500`; update it if either changes.

This host's network DNS server does not answer UDP queries from containers.
Apply `coredns-custom.yaml` so CoreDNS forwards Docker Hub and image CDN DNS
queries to the host's TCP-capable LAN resolver. Update `192.168.2.253` if the
LAN resolver changes:

```bash
kubectl apply -f helm/harbor-proxy/coredns-custom.yaml
```

Kubernetes workloads should use image references under
`192.168.2.21:5000/nyc-data-platform/...` and attach an image pull secret for
that registry in each workload namespace. Containerd routes those pulls
through the proxy to the host Harbor instance. Reserve the host LAN IP or
update `values.yaml`, the Jenkins folder properties, and the node registry
configuration together if it changes.
