# Trino Helm Chart Notes

This directory contains a small wrapper chart around the official Trino
community chart. Keep project-specific configuration here; do not edit the
upstream dependency templates under `charts/trino-1.40.0.tgz`.

## Chart and Compose mapping

- `Chart.yaml` pins upstream chart `trino` 1.40.0, whose application version is
  Trino 476. Keep the app version aligned with `local/docker-compose.development.yaml`
  unless the project intentionally upgrades Trino.
- `values-k3d.yaml` is the local k3d profile. It runs a coordinator-only cluster
  and enables work on the coordinator, matching the Compose single-node setup.
- The catalog set mirrors Compose: `datamart`, `dwh`, `silver`, and `cassandra`.
  Keep names and connector properties consistent with
  `src/development/trino/catalog/`.
- Datamart uses the Kubernetes service
  `datamart-postgres.storage-ns.svc.cluster.local:5432`.
- The Hive Metastore runs in `computing-ns` at
  `hive-metastore.computing-ns.svc.cluster.local:9083`. Deploy
  `helm/hive-metastore` before Trino.
- MinIO uses the `storage-ns` Kubernetes service. Cassandra uses the
  Docker host LAN address and its Compose-published port in `values-k3d.yaml`.
  Update the Cassandra endpoint when the host or port changes. Do not use
  Compose-only DNS names from a Kubernetes pod.
- Superset's k3d values should use
  `trino.computing-ns.svc.cluster.local:8080`. Upgrade Superset after Trino is
  available to apply that connection setting.

## Secrets

`create-secrets.sh` sources the repository root `.env` and creates the
`trino-catalog-credentials` Secret with the current MinIO and datamart
credentials. Infisical syncs the MinIO endpoint separately. For the datamart
cutover, validate the credentials in `trino-datamart-credentials` against
PostgreSQL before adding the `values-infisical-datamart.yaml` overlay.

Keep credentials in Kubernetes Secrets. Do not put credential values in
`values-k3d.yaml`, catalog ConfigMaps, templates, documentation, or command-line
Helm `--set` arguments. The catalog files should refer to credential
environment variables through Trino's `${ENV:NAME}` substitution.

## Ingress and metrics

- The ingress is exposed through the existing `nginx` IngressClass at
  `trino.localhost`; the local k3d mapping serves it on port 8080.
- The chart's JMX exporter sidecar and coordinator ServiceMonitor are enabled.
  Keep the ServiceMonitor label `release: prometheus-stack`, which matches this
  repository's Prometheus selector. Worker monitoring is disabled because the
  profile runs no workers.

## Dependency and deployment workflow

Set up Infisical and wait for the MinIO endpoint Secret to sync as described in
`README.md`. On a fresh deployment, run `./helm/trino/create-secrets.sh computing-ns`
before Helm. Run the deployment commands from the repository root.

```bash
helm dependency update helm/trino
helm upgrade --install trino helm/trino \
  --namespace computing-ns --create-namespace \
  -f helm/trino/values-k3d.yaml \
  --wait --timeout 15m
```

The dependency lock and archive in `Chart.lock` and `charts/` should stay aligned
with `Chart.yaml`. Do not replace the pinned dependency with a floating version.

Before deploying, check the target context, available disk, and the external
services used by the catalogs. This k3d kubelet needs at least 15% free image
and node filesystem space (5% hard threshold plus 10% minimum reclaim). A Trino
image pull can cause node disk pressure and evictions when that headroom is
missing. Expand Docker storage or clean unused images before installing; do not
work around disk pressure with a pod toleration.

To inspect rendered resources without applying them:

```bash
helm template trino helm/trino \
  --namespace computing-ns \
  -f helm/trino/values-k3d.yaml
```

After deployment, check pod and ingress status, the ServiceMonitor, and the
catalog list with the commands in `README.md`. A Helm template render does not
confirm that the external Compose dependencies are reachable from the cluster.
