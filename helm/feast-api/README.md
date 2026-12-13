# Feast API Helm chart

This chart deploys the Feast online API (`feast serve`, port 6566) and offline
API (`feast serve_offline`, port 8815) from the same image. It creates a
ClusterIP Service per API and an Ingress with a separate host for each. The
chart can run `feast apply` as a pre-install/pre-upgrade hook to initialize the
SQL registry before the APIs start.
Online API Prometheus metrics are enabled by default on port 8000 at
`/metrics`. The online Service exposes this named `metrics` port. Pod scrape
annotations are included for annotation-based Prometheus discovery.

For Prometheus Operator installations, set
`metrics.serviceMonitor.enabled=true` to create a ServiceMonitor (requires the
Prometheus Operator CRD). Add any labels required by your Prometheus selector
under `metrics.serviceMonitor.additionalLabels`.

## Configure and install

The chart does not deploy the registry PostgreSQL, Trino, or Redis. In the
local k3d environment, Trino's `datamart` catalog queries the existing
`datamart-postgres` service, while Feast connects to Trino and a separate Redis
release. Install Redis first, then sync the registry PostgreSQL credentials
into the Feast and Airflow namespaces without putting the values in Helm:

```bash
helm upgrade --install feast-redis ./helm/redis \
  --namespace feature-serving-ns --create-namespace --wait
python3 helm/feast-api/scripts/sync-runtime-secret.py
```

The script creates `feast-runtime-credentials` in `feature-store` and `airflow`
from the `datamart-postgres-auth` Secret. It builds the Feast SQL registry URL
using the existing datamart database credentials. Trino catalog credentials
remain configured in the Trino release. For another cluster, pass the source
secret, namespace, and PostgreSQL service host to the script. Both target
namespaces must exist for the default command. On a fresh cluster where
Airflow is not installed yet, sync only the API Secret with:

```bash
python3 helm/feast-api/scripts/sync-runtime-secret.py \
  --target-namespaces feature-serving-ns
```

Set `ingress.className` to the installed controller's ingress class and set
the online and offline hosts to DNS names that resolve to the controller:

```bash
helm upgrade --install feast-api ./helm/feast-api \
  --namespace feature-serving-ns --create-namespace \
  -f helm/feast-api/values-k3d.yaml \
  --wait --timeout 10m
```

The k3d profile uses the Harbor `dev` image tag produced by the feature-store
Jenkins multibranch job, the `harbor-image-pull` Secret, the existing Trino
service (`trino.computing-ns.svc.cluster.local:8080`), and the `feast-redis` ClusterIP
service. Trino reads `datamart.public.online_feature`; historical retrieval
uploads entity dataframes to the `silver.default` schema, which must allow
table creation. The Airflow materializer uses this same image tag. Its ingress hosts are
`feast-online.localhost.com` and `feast-offline.localhost.com`.

In-cluster clients can use the Services directly:

- Online: `http://feast-api-online.feature-serving-ns.svc.cluster.local:6566`
- Offline: `feast-api-offline.feature-serving-ns.svc.cluster.local:8815`

Ingress hosts route to the same backends for clients outside the cluster.
For SDK clients, use the full `http://` URL for the online server and the
offline host and port in the Feast remote offline-store configuration.

The Airflow `feast_materialization_dag` runs `feast materialize-incremental`
hourly. Its Kubernetes task pod uses the same Feast image and runtime Secret to
read through Trino and write online features to Redis.

If the deployed Harbor image uses a PostgreSQL offline store, add
`-f helm/feast-api/values-k3d-postgres.yaml` after the base k3d profile. Set
`FEAST_OFFLINE_STORE_TYPE=postgres` in Airflow’s `airflow-registry-config`
ConfigMap in `orchestrator-ns` and restart the DAG processor to reload it.
This profile reads features directly from the datamart and uses the same Redis service.

For an initial load of historical rows older than the FeatureView TTL, run a
one-time `feast materialize START END` job with the same image, Feast
configuration, and `feast-runtime-credentials` Secret. Incremental runs only
cover the current TTL window. This cluster's existing October–November 2025
rows were backfilled once; Redis now contains those online feature keys.
