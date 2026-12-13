# Deploy analytics, feature serving, and operations

Run the commands from the repository root using the
`k3d-data-platform-cluster` context. Complete [foundation setup](SETUP.md)
and the [offline and online pipeline steps](PIPELINES.md) first.

## 6. Deploy analytics and feature serving

### Trino

Trino uses Hive Metastore, MinIO, datamart PostgreSQL, and Cassandra. The
default catalog values contain the original Cassandra host. Override the
catalog with the Docker host address configured for the source stack.

```bash
scripts/setup/foundation/sync-storage-secret.sh trino
bash helm/trino/create-secrets.sh computing-ns

(
  set -e
  source .env
  : "${K8S_SOURCE_DB_HOST:?Set K8S_SOURCE_DB_HOST in .env}"
  catalog_file="$(mktemp)"
  trap 'rm -f "$catalog_file"' EXIT
  cat > "$catalog_file" <<PROPERTIES
connector.name=cassandra
cassandra.contact-points=$K8S_SOURCE_DB_HOST
cassandra.load-policy.dc-aware.local-dc=datacenter1
PROPERTIES
  helm upgrade --install trino helm/trino -n computing-ns \
    -f helm/trino/values-k3d.yaml -f helm/trino/values-infisical-datamart.yaml \
    --set-file "trino.catalogs.cassandra=$catalog_file" --wait --timeout 15m
)
kubectl -n computing-ns exec deploy/trino-coordinator -- trino --execute 'SHOW CATALOGS'
kubectl -n computing-ns exec deploy/trino-coordinator -- trino --execute 'SHOW SCHEMAS FROM datamart'
```

Use Trino's Universal Auth identity at the prompt. The overlay selects
Infisical's datamart Secret. The Trino secret helper supplies the MinIO
credentials from `.env`. Check the catalog queries before installing Superset
or the Trino-backed Feast profile.
[Trino k3d chart guide](../../helm/trino/README.md)

### Superset dashboards

Copy `src/development/dashboard/.env.runtime.example` to
`src/development/dashboard/.env.runtime` and replace the placeholder secrets.
The helper creates the application and metadata PostgreSQL Secrets in
`dashboard-ns`. In the command below, the Superset pod uses the Harbor image
published by the serving build.

```bash
export HARBOR_REGISTRY=localhost:5000
export HARBOR_K3D_REGISTRY=harbor.code-repository.services.local:5000
scripts/setup/images/publish.sh serving
bash helm/superset/create-secrets.sh dashboard-ns
helm upgrade --install superset helm/superset -n dashboard-ns \
  -f helm/superset/values-k3d.yaml --no-hooks \
  --set-string "superset.image.repository=$HARBOR_K3D_REGISTRY/nyc-data-platform/nyc-taxi-superset" \
  --set 'superset.imagePullSecrets[0].name=harbor-image-pull' \
  --wait --timeout 15m
kubectl -n dashboard-ns get pods,ingress
```

Sign in at [Superset](http://superset.localhost:8080) with the configured
admin credentials. Open SQL Lab and query
`datamart.public.team_a_monitoring_dashboard` through Trino after the
dashboard DAG has written rows.
[Superset k3d chart guide](../../helm/superset/README.md)

### Feast API and Redis

Use the `development-feature-store:dev` image from the serving build. If you
skipped Superset, run `scripts/setup/images/publish.sh serving` first with
`HARBOR_REGISTRY` exported. The online API reads features from persistent
Redis. The offline API queries Trino, and Feast keeps its SQL registry in
datamart PostgreSQL.

```bash
helm upgrade --install feast-redis helm/redis -n feature-serving-ns \
  --wait --timeout 5m
python3 helm/feast-api/scripts/sync-runtime-secret.py
helm upgrade --install feast-api helm/feast-api -n feature-serving-ns \
  -f helm/feast-api/values-k3d.yaml --wait --timeout 10m
kubectl -n feature-serving-ns get pods,svc,ingress
```

Test the online API, then enable `feast_materialization_dag` in Airflow.
For replayed historical rows beyond the feature TTL, use the chart guide's
one-time materialization procedure. Verify a lookup using a pickup zone
present in the materialized window through the repository's Feast notebook.

```bash
curl -fsS -H 'Host: feast-online.localhost.com' http://localhost:8080/health
```

From inside the cluster, use
`feast-api-online.feature-serving-ns.svc.cluster.local:6566` and
`feast-api-offline.feature-serving-ns.svc.cluster.local:8815`. For local
clients that require the configured ingress hostnames, map
`feast-online.localhost.com` and `feast-offline.localhost.com` to their
Docker host or use Service port-forwarding.
[Feast chart and materialization guide](../../helm/feast-api/README.md) · [Feast retrieval notebook](../../tests/featurestore.ipynb)

## 7. Install monitoring

The Prometheus CRDs were created during ingress setup. Install the vendored
kube-prometheus-stack chart with its Spark and Grafana persistence overlays.
Choose a Grafana admin password before running the Secret command. Preserve
the existing Secret on reinstalls unless you intend to rotate it.

```bash
read -rsp 'Grafana admin password: ' GRAFANA_PASSWORD
printf '\n'
kubectl -n monitoring create secret generic grafana-admin \
  --from-literal=admin-user=admin --from-literal="admin-password=$GRAFANA_PASSWORD"
unset GRAFANA_PASSWORD

helm upgrade --install prometheus-stack helm/kube-prometheus-stack -n monitoring \
  -f helm/kube-prometheus-stack/values-spark.yaml \
  -f helm/kube-prometheus-stack/values-grafana-persistence.yaml \
  --wait --timeout 15m
kubectl apply -k src/observability/grafana
kubectl apply -k src/observability/grafana/jenkins
kubectl apply -k src/observability/metrics
kubectl get pods,pvc,ingress -n monitoring
kubectl get servicemonitors -A -l release=prometheus-stack
```

Open [Grafana](http://grafana.localhost:8080) and query `up` in Explore.
Check that the expected pipeline and ingress targets show `1`. The Grafana
sidecar discovers the repository dashboards from ConfigMaps.
[Platform dashboards and metrics](../../README.md#metrics-with-prometheus-and-grafana)

## 8. Install centralized logging

The vendored ECK operator manages Elasticsearch, Kibana, and Filebeat. The
installer creates the operator and logging namespaces, starts Elasticsearch,
configures the ingest pipeline, and deploys Filebeat.

```bash
KUBE_CONTEXT=k3d-data-platform-cluster bash helm/eck-stack/install.sh
kubectl -n logging get elasticsearch,kibana,beats,pods,ingress
```

Open [Kibana](http://kibana.localhost:8080) as `elastic`. Retrieve the
password privately from the `logging/elasticsearch-es-elastic-user` Secret.
In Discover, select or create the `kubernetes-logs-*` data view using
`@timestamp`. Filter on `kubernetes.namespace: "orchestrator-ns"` or
`"computing-ns"` and verify that recent pod logs appear.
[Logging chart, login, and dashboard guide](../../helm/eck-stack/README.md)

## 9. Install Jenkins

Build the Kubernetes agent and apply the deployer RBAC. The host-side
Docker login and Infisical pull Secret are prerequisites. The controller
uses the registry hostname inside k3d for its agent and Docker-in-Docker
pushes.

```bash
export HARBOR_REGISTRY=localhost:5000
export HARBOR_K3D_REGISTRY=harbor.code-repository.services.local:5000
scripts/setup/images/publish.sh jenkins
kubectl apply -f helm/jenkins/deployer-rbac.yaml
helm upgrade --install jenkins helm/jenkins -n jenkins \
  -f helm/jenkins/values-k3d.yaml \
  -f src/observability/jenkins/values-prometheus.yaml \
  --set-string "agent.image.registry=$HARBOR_K3D_REGISTRY" \
  --set-string "agent.additionalContainers[0].args=--tls=false --insecure-registry=$HARBOR_K3D_REGISTRY" \
  --wait --timeout 10m
kubectl -n jenkins get pods,ingress,servicemonitors
```

Open [Jenkins](http://jenkins.localhost:8080). Retrieve the initial admin
password from the mounted Secret as described in the chart guide. In
**Manage Jenkins → Plugins**, install Folder Properties, GitHub, GitHub
Branch Source, and Docker Pipeline if they are missing. Restart Jenkins if
prompted. In Jenkins Credentials, add the GitHub repository credential and Harbor
push robot credential with the IDs in the pipeline setup guide.
[Jenkins k3d chart guide](../../helm/jenkins/K3D.md) · [Jenkins credential IDs](../../src/jenkins/SETUP.md#jenkins-credentials)

Set `JENKINS_USER` and `JENKINS_API_TOKEN` in your shell from your Jenkins
account and review the setup guide's repository and branch settings. Then
register the jobs and configure multibranch discovery. For a fork, export
`GITHUB_REPOSITORY` and update the repository URL in the multibranch Groovy
script before running it.

```bash
export JENKINS_URL=http://jenkins.localhost:8080
HARBOR_REGISTRY="$HARBOR_K3D_REGISTRY" bash src/jenkins/create-pipelines.sh
```

Run `src/jenkins/configure-multibranch-jobs.groovy` from **Manage Jenkins →
Script Console**. Run an image build, confirm the tag in Harbor, then run
`offline-airflow-dag-sync` and check the resulting Git revision and DAGs
in Airflow. If you are using GitHub push triggers, set the repository
webhook to a Jenkins URL that GitHub can reach, ending in
`/github-webhook/`.
[Pipeline job setup](../../src/jenkins/SETUP.md#create-the-folder-properties-and-pipeline-jobs) · [Airflow DAG publishing](../../DAG_SYNC.md)

## Verify the platform

```bash
helm list -A
kubectl get ingress,pvc -A
kubectl get events -A --field-selector type=Warning --sort-by=.lastTimestamp
kubectl top nodes
```

For `ImagePullBackOff`, check the image tag in Harbor, the hostname on the
pod image, and the `harbor-image-pull` Secret in the pod's namespace. If
Harbor moved, rerun the proxy setup with the new `HARBOR_PROXY_HOST`. If
pods remain Pending, inspect their events for CPU, memory, or PVC
constraints. Use the per-pipeline checks in [PIPELINES.md](PIPELINES.md) to
verify batch output and streaming writes.
