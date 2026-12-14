# ECK operator chart

This vendored Elastic Cloud on Kubernetes operator chart is pinned at 3.5.0.
It installs cluster-scoped CRDs and watches Elasticsearch, Kibana, Beats, and
Logstash resources. The local logging stack is configured in
`../eck-stack/values-logging.yaml`.

## Local cluster use

- Context: `k3d-data-platform-cluster`.
- Operator release: `elastic-operator`, namespace `elastic-system`.
- Logging resources are in namespace `logging`; Kibana ingress is
  `http://kibana.localhost:8080` through the existing `nginx` IngressClass.
- Keep ECK operator and stack versions aligned with `../eck-stack/Chart.yaml`
  and `../eck-stack/install.sh`.

Run `bash helm/eck-stack/install.sh` from the repository root to install or
upgrade the operator and stack together. To upgrade only the operator:

```bash
kubectl config current-context
helm upgrade --install elastic-operator helm/eck-operator \
  -n elastic-system --create-namespace --wait --timeout 10m
kubectl rollout status statefulset/elastic-operator -n elastic-system
```

CRDs are cluster-scoped. Review the chart diff and CRD upgrade guidance before
changing versions; do not remove CRDs as part of routine cleanup because that
can delete or orphan managed resources.
