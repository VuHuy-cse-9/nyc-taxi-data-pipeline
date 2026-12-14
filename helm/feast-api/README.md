# Feast API Helm chart

This chart deploys the Feast online API (`feast serve`, port 6566) and offline
API (`feast serve_offline`, port 8815) from the same image. It creates a
ClusterIP Service per API. The offline Service exposes Arrow Flight gRPC
on port 8815 and an HTTP API on port 8081. NGINX routes both protocols on
the offline hostname. The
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

The k3d ingress listens on host port 8080. On the k3d host, open
`http://feast-online.localhost:8080/docs` for online Swagger and
`http://feast-offline.localhost:8080/docs` for offline Swagger. Arrow Flight
also uses `feast-offline.localhost:8080`. For clients on the LAN, configure DNS
for the k3d host or pass LAN-specific names in `ingress.online.additionalHosts` and
`ingress.offline.additionalHosts`. Include the corresponding `.localhost`
names in each list to keep local access.

To use the existing `.localhost.com` names, add DNS records or hosts-file
entries on the client machine. Use the k3d host's LAN address from other
machines. On the k3d host, the hosts-file entry is:

```text
127.0.0.1 feast-online.localhost.com feast-offline.localhost.com
```

Check the online API at `http://feast-online.localhost.com:8080/health`.
For historical retrieval with the Feast SDK, set the remote offline store host to
`feast-offline.localhost.com` and its port to `8080`. The offline server
speaks Arrow Flight over plaintext gRPC in this profile.

The offline Swagger UI runs `POST /get-historical-features`. Send a list of
feature references and timestamped taxi entities:

```json
{
  "features": ["taxi_zone_window_features:demand_per_zone"],
  "entities": [
    {
      "pulocationid": 43,
      "taxi_type": "green_taxi",
      "event_timestamp": "2025-11-07T16:20:10Z"
    }
  ]
}
```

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
