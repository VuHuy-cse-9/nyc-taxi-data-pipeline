# Flink Kubernetes Operator

This Helm release installs the Apache Flink Kubernetes Operator 1.16.0 and
creates four operator-managed Flink 2.2 Python applications. They consume the
existing raw CDC topics (`raw.datasource3.fhvhv_taxi`,
`raw.public.green_taxi`, and `raw.default.yellow_taxi`), write normalized rows
to `clean.fhvhv_taxi`, `clean.green_taxi`, and `clean.yellow_taxi`, and then
write online aggregates to `online-feature`.

The upstream operator chart is vendored from Apache's
[`release-1.16.0` chart source](https://github.com/apache/flink-kubernetes-operator/tree/release-1.16.0/helm/flink-kubernetes-operator)
under `charts/flink-kubernetes-operator` so installs do not depend on the
downloads.apache.org chart index. Build the image from the repository root and
push it to the registry reachable by Kubernetes before installing the chart:

```bash
docker build -f src/online_pipeline/stream_engine/Dockerfile.kubernetes \
  -t localhost:5000/nyc-data-platform/online-flink-k8s:1.2 .
docker push localhost:5000/nyc-data-platform/online-flink-k8s:1.2

kubectl create namespace computing-ns --dry-run=client -o yaml | kubectl apply -f -
kubectl get secret harbor-image-pull -n orchestrator-ns -o yaml \
  | sed 's/namespace: orchestrator-ns/namespace: computing-ns/' \
  | kubectl apply -f -
helm upgrade --install taxi-streaming helm/flink-operator \
  --namespace computing-ns --wait --timeout 10m
```

The operator supports Flink 2.2. The operator webhook is disabled in the local values to
avoid requiring cert-manager; enable it and install cert-manager for a
production cluster.

The default Kafka and Schema Registry endpoints match the CFK services from
`helm/confluent/platform.yaml`. Override these for a separately hosted broker:

```bash
helm upgrade --install taxi-streaming helm/flink-operator -n computing-ns \
  --set flink.kafkaBootstrapServers=broker.example.net:9092 \
  --set flink.schemaRegistryHostPort=schemaregistry.example.net:8081 \
  --wait --timeout 10m
```

The Flink jobs use an exponential-delay restart strategy so a temporary Kafka
outage or startup race does not permanently fail the job. Increment
`flink.restartNonce` in `values.yaml` and run `helm upgrade` to explicitly
restart all managed jobs.

Each job uses one TaskManager slot. The preprocessing jobs use a 1280 MiB
JobManager and a 1792 MiB TaskManager. The windowed feature job has 1536 MiB
and 2 GiB respectively. The single-node k3d profile mounts the shared
`taxi-flink-savepoints` claim in both managers so operator upgrades can restore
job state and Kafka offsets. The claim is retained on Helm uninstall. When
migrating an existing stateless deployment, stage its savepoint on the claim
before changing resources.

## Prometheus metrics and Grafana

The chart exposes the operator's Prometheus metrics on port `9999` and each
managed Flink JobManager and TaskManager on port `9249`. It creates a
`taxi-flink-metrics` ServiceMonitor labeled `release: prometheus-stack`, which
matches the Prometheus selector in this repository's kube-prometheus-stack
release. The Flink image already includes the Prometheus reporter plugin.

The chart also installs a Grafana dashboard ConfigMap in the `monitoring`
namespace. The Grafana dashboard sidecar discovers it using the
`grafana_dashboard: "1"` label. After upgrading the release, open
`http://grafana.localhost:8080` and select **NYC Taxi Flink Overview**. It
shows record input/output rates, stable/failed deployments, and TaskManager
heap usage. Prometheus metrics are also available in Grafana Explore.

Upgrade the release to turn on collection:

```bash
helm upgrade taxi-streaming helm/flink-operator \
  --namespace computing-ns --wait --timeout 10m
kubectl get servicemonitor taxi-flink-metrics -n computing-ns
```

Flink reporter settings apply when its JobManager and TaskManager processes
start, so this upgrade rolls the managed jobs. The operator metrics reporter
is configured separately from the reporters in each `FlinkDeployment`.

The Flink Web UI is exposed by the `nginx` IngressClass at
`http://flink.localhost:8080` on this k3d setup. The UI is the
`online-taxi-features` application; each FlinkDeployment has its own cluster
and REST service.

The image contains PyFlink 2.2, this repository's streaming modules, and the
connector JARs from `assets/jars/`. Never commit broker credentials. If the
hosted broker requires SASL/TLS, add its credentials and client properties to
Kubernetes Secrets and configure Flink's Kafka connector properties before
deploying.
