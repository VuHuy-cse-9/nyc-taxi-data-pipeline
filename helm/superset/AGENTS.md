# Superset Helm deployment guide

This wrapper installs Apache Superset with project image, metadata database,
Trino connection, dashboard provisioning, and StatsD metrics. Read `README.md`
for the complete build, secrets, and startup workflow.

## Build and deploy

Build/import the application image and create credentials using the helper
scripts. Root `.env` and `src/development/dashboard/.env.runtime` are local
inputs; keep their values out of Helm arguments and Git.

```bash
docker build -f helm/superset/Dockerfile -t nyc-taxi-superset:6.0.0 .
k3d image import nyc-taxi-superset:6.0.0 --cluster data-platform-cluster
helm dependency update helm/superset
./helm/superset/create-secrets.sh dashboard-ns
helm upgrade --install superset helm/superset -n dashboard-ns --create-namespace \
  -f helm/superset/values-k3d.yaml --no-hooks --wait --timeout 15m
```

The release queries dashboard data through Trino. Trino accesses the datamart
catalog, so Superset requires no direct datamart credentials or endpoint.
When the Trino endpoint changes, update `values-k3d.yaml` and reapply.
The chart's init hook is disabled; preserve the ordered initialization in the
web container.

## Inspect

```bash
kubectl get pods,ingress,servicemonitor -n dashboard-ns
helm lint helm/superset -f helm/superset/values-k3d.yaml
```

The local UI is `http://superset.localhost:8080` through IngressClass `nginx`.
