# Shared Harbor proxy for local k3d

This chart provides an optional `harbor-proxy` NodePort service in namespace
`image-registry`; it is not the Harbor registry itself. The active k3d containerd
mirror uses the Docker network gateway `172.18.0.1:5000` directly. The proxy
NodePort is `30500` for other clients.

## Use and maintenance

Deploy/update the proxy only when clients need the NodePort service. Configure
the direct registry mirror on each k3d node as described in `README.md`:

```bash
kubectl config current-context
helm upgrade --install harbor-proxy helm/harbor-proxy \
  -n image-registry --create-namespace --wait
kubectl get svc harbor-proxy -n image-registry
kubectl apply -f helm/harbor-proxy/coredns-custom.yaml
```

`registries-k3d.yaml` must be installed at
`/etc/rancher/k3s/registries.yaml` on every node, followed by a controlled K3s
restart. Follow `README.md` and coordinate that restart; it interrupts local
workloads. Update the LAN/node addresses together if they change. Workload
namespaces still need their own `harbor-image-pull` Secret scoped to the
registry hostname in the image reference. Do not commit registry credentials.
