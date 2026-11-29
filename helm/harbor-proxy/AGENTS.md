# Shared Harbor proxy for local k3d

This chart provides the `harbor-proxy` NodePort service in namespace `registry`.
It is a network bridge for k3d/containerd image pulls; it is not the Harbor
registry itself. The host Harbor endpoint is `192.168.2.21:5000` and the proxy
NodePort is `30500` on the current k3d server address `172.18.0.2`.

## Use and maintenance

Deploy/update the proxy before configuring each k3d node's registry mirror:

```bash
kubectl config current-context
helm upgrade --install harbor-proxy helm/harbor-proxy \
  -n registry --create-namespace --wait
kubectl get svc harbor-proxy -n registry
kubectl apply -f helm/harbor-proxy/coredns-custom.yaml
```

`registries-k3d.yaml` must be installed at
`/etc/rancher/k3s/registries.yaml` on every node, followed by a controlled K3s
restart. Follow `README.md` and coordinate that restart; it interrupts local
workloads. Update the LAN/node addresses together if they change. Workload
namespaces still need their own `harbor-image-pull` Secret when Harbor requires
authentication. Do not commit registry credentials.
