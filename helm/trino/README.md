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

### Sync datamart credentials from Infisical

In Infisical, set `postgres_golden_db`, `postgres_golden_endpoint`,
`postgres_golden_port`, `postgres_golden_user`, and `postgres_golden_password`
to the existing datamart connection settings. The
[Trino resource manifest](../infisical/trino/infisical-resources.yaml) reads
from `data-platform-storage-vs-z0`, environment `dev`, and path `/`. Edit that source if
the datamart keys are stored elsewhere. Give Trino's machine identity read
access to those keys. Use its **Universal Auth Client ID** and a client secret
with no use limit.

Create the namespace and install or upgrade the Infisical Secrets Operator so
it watches `trino`. For a new Infisical installation, follow the
[k3d setup guide](../infisical/README-k3d.md) first.

```bash
kubectl create namespace trino --dry-run=client -o yaml | kubectl apply -f -
./helm/infisical-secrets-operator/install-k3d.sh secret-management
./helm/infisical/trino/configure-auth.sh
kubectl -n trino wait --for=condition=secrets.infisical.com/LastReconcileStatus \
  infisicalstaticsecret/datamart-credentials --timeout=120s
kubectl -n trino wait --for=condition=secrets.infisical.com/LastReconcileStatus \
  infisicalstaticsecret/minio-endpoint --timeout=120s
```

The script prompts for Trino's Universal Auth credentials and applies the
manifest that syncs `trino/trino-datamart-credentials`. It also applies
[`minio-endpoint.yaml`](../infisical/trino/minio-endpoint.yaml), which syncs the
bare host and port from `minio_endpoint` in `data-platform-storage-vs-z0` / `dev` / `/`
to `trino-minio-endpoint`. The `dwh` and `silver` catalogs add `http://`.
To change only the datamart source
after initial setup, edit the manifest and reapply it with `kubectl apply -f
helm/infisical/trino/infisical-resources.yaml`.

### Install or upgrade Trino

The standard Helm values use `trino-catalog-credentials` for the existing
MinIO and datamart credentials, and `trino-minio-endpoint` for the Infisical
endpoint. For a fresh installation, populate the credentials in the root
`.env` and run `./helm/trino/create-secrets.sh trino`. Wait for the endpoint
Secret to sync before upgrading Trino.

After the credentials in `trino-datamart-credentials` pass a PostgreSQL login
check, add `-f helm/trino/values-infisical-datamart.yaml` after the base values
in the Helm command below. The overlay lists the synced datamart credentials
last, so they supply all five `DATAMART_*` keys used by the JDBC catalog. Keep
the overlay in subsequent upgrades once the datamart cutover is complete.

```bash
helm dependency update helm/trino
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
kubectl exec -n trino deploy/trino-coordinator -- trino --execute 'SHOW SCHEMAS FROM datamart'
```
