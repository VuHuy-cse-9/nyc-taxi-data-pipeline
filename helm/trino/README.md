# Trino on k3d

This wrapper installs the official Trino community chart 1.40.0 and Trino
476, matching `local/docker-compose.development.yaml`. It runs the single coordinator
as the query worker, preserves the `datamart`, `dwh`, `silver`, and `cassandra`
catalogs, and exposes the UI/API through the existing nginx IngressClass.

The datamart catalog connects to the Kubernetes PostgreSQL service at
`datamart-postgres.data-platform.svc.cluster.local:5432`. MinIO uses the
Kubernetes service in `storage-lakehouse`. The Hive Metastore runs in
`data-platform` at `hive-metastore.data-platform.svc.cluster.local:9083`;
install it before Trino with `helm/hive-metastore/README.md`. Cassandra uses
the Docker host address `192.168.2.21` and its Compose-published port. Change
the Cassandra endpoint in `values-k3d.yaml` if the host address changes. The JMX
exporter sidecar and
chart-provided ServiceMonitor use the Prometheus selector label
`release: prometheus-stack`.
The coordinator metrics are displayed by the provisioned **Trino Overview**
Grafana dashboard; apply `kubectl apply -k src/observability/grafana` after
deploying the monitoring stack.

Before installing, ensure the k3d node has at least 15% free image and node
filesystem space. This cluster's kubelet requires 5% free space plus 10%
minimum reclaim; when below that level it can taint the node and evict Trino.
Expand Docker disk or clean unused images before deployment and before
increasing Trino's local data or query spill usage.

Set the MinIO and datamart credentials in the root `.env`; the helper creates a
Kubernetes Secret without embedding those values in Helm configuration.

```bash
helm dependency update helm/trino
./helm/trino/create-secrets.sh trino
helm upgrade --install trino helm/trino \
  --namespace trino --create-namespace \
  -f helm/trino/values-k3d.yaml \
  --wait --timeout 15m
```

Trino is available at `http://trino.localhost:8080` with the project's k3d
port mapping. The Superset k3d values point its Trino connection at
`trino.trino.svc.cluster.local:8080`; apply the Superset Helm upgrade after
Trino is running to apply that change.

Check the catalog list and metrics scrape:

```bash
kubectl get pods,ingress,servicemonitor -n trino
kubectl exec -n trino deploy/trino-coordinator -- trino --execute 'SHOW CATALOGS'
```
