# Prometheus monitoring stack on k3d

This is the vendored `kube-prometheus-stack` chart, pinned to 93.9.0. The live
release is `prometheus-stack` in namespace `monitoring`; local chart values use
that namespace and Grafana ingress is served by the shared `nginx` controller.

## Local access and credentials

- Grafana: `http://grafana.localhost:8080`.
- Grafana credentials come from the `grafana-admin` Secret in `monitoring`;
  `grafana-admin-secret.yaml` is local/ignored. Do not read or print its values.
- Other apps' ServiceMonitors must carry label `release: prometheus-stack` to
  match the configured selector.

```bash
kubectl config current-context
kubectl get ingressclass nginx
helm upgrade --install prometheus-stack prometheus-community/kube-prometheus-stack \
  --version 93.9.0 -n monitoring --create-namespace \
  -f helm/kube-prometheus-stack/values.yaml \
  -f helm/kube-prometheus-stack/values-grafana-persistence.yaml --wait --timeout 15m
kubectl get pods,ingress,servicemonitors -n monitoring
```

CRDs are cluster-scoped and consumed by Feast, Superset, Trino, and other
ServiceMonitor resources. Review CRD and chart upgrade notes before changing
versions. Keep scrape labels consistent and do not add a second monitoring
release with overlapping CRDs.
