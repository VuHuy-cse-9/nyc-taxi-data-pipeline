# Superset on k3d

This release installs the upstream Apache Superset chart 0.22.8 with the
project's Superset 6.0.0 image. It carries over the Compose metadata database,
Trino connection, Python configuration, and dashboard provisioning. Metadata
PostgreSQL and the StatsD exporter run in Kubernetes. Superset reads dashboard
data through Trino, which reaches the datamart catalog. Trino is reached at
`trino.computing-ns.svc.cluster.local:8080`.

The `superset` chart has no ServiceMonitor setting and Superset does not expose
a Prometheus endpoint by default. The web process uses `StatsdStatsLogger` to
send metrics to a `prom/statsd-exporter` Deployment. The accompanying
ServiceMonitor is labeled `release: prometheus-stack`, matching this
repository's Prometheus selector.

## Deploy to the local cluster

The deployment expects the `k3d-data-platform-cluster` context, `local-path`
StorageClass, nginx IngressClass, and Trino reachable at
`trino.computing-ns.svc.cluster.local:8080` (override the host and port in
`values-k3d.yaml` when needed). Set Superset credentials in
`src/development/dashboard/.env.runtime`; the secret creation script reads
that ignored file and does not put credential values in Helm release values.
After changing the ignored env file, rerun the secret script and restart the
web deployment so the pods reload the updated secrets. After rebuilding the
image with the same tag, import it and restart the deployment as well.

```bash
docker build -f helm/superset/Dockerfile \
  -t nyc-taxi-superset:6.0.0 .
k3d image import nyc-taxi-superset:6.0.0 --cluster data-platform-cluster
helm dependency update helm/superset
./helm/superset/create-secrets.sh dashboard-ns
helm upgrade --install superset helm/superset \
  --namespace dashboard-ns --create-namespace \
  -f helm/superset/values-k3d.yaml \
  --no-hooks \
  --wait --timeout 15m
```

The ingress URL is `http://superset.localhost:8080` with the repository's k3d
port mapping. The metadata database uses a 5Gi `local-path` volume. This is
node-local development storage, not a highly available database. Back up the
PVC before replacing the release or cluster. The chart's init hook is disabled;
the Superset web container runs the metadata migration, role initialization,
admin/dashboard provisioning, then starts the web server in that order.

Check deployment and scraping:

```bash
kubectl get pods,ingress,servicemonitor -n dashboard-ns
kubectl get servicemonitor superset-statsd-exporter -n dashboard-ns -o yaml
kubectl port-forward -n dashboard-ns svc/superset-statsd-exporter 9102:9102
curl http://localhost:9102/metrics
```

The exporter endpoint is available immediately. Superset metric series appear
after requests reach the web process; check `statsd_exporter_lines_total` and
`superset_*` series after opening the Superset UI.

## Retrieve the admin credentials

The admin username and password are stored in the `superset-env` Secret in the
`dashboard-ns` namespace. Read them with:

```bash
kubectl get secret superset-env -n dashboard-ns \
  -o jsonpath='{.data.SUPERSET_ADMIN_USERNAME}' | base64 --decode; echo

kubectl get secret superset-env -n dashboard-ns \
  -o jsonpath='{.data.SUPERSET_ADMIN_PASSWORD}' | base64 --decode; echo
```

The source values are `SUPERSET_ADMIN_USERNAME` and `SUPERSET_ADMIN_PASSWORD`
in `src/development/dashboard/.env.runtime`. After changing them, rerun
`./helm/superset/create-secrets.sh dashboard-ns` and restart the Superset web
deployment so the pod loads the updated Secret.
