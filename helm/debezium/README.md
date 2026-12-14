# Debezium sources for the Compose databases

The cluster context checked for this setup is `k3d-data-platform-cluster`.
The namespace is `message-queue-ns`; the existing ingress class is `nginx`, and the
cluster's default storage class is `local-path`. No PVC is needed by the
Debezium operator or this Connect worker: connector offsets/configuration are
stored in Kafka, and the worker itself is stateless.

## Components and traffic paths

- The upstream `debezium/debezium-operator` chart installs the Debezium Server
  operator. That operator manages `DebeziumServer` custom resources; it does
  not provide the Kafka Connect `/connectors` REST API.
- `connect-and-ingress.yaml` therefore also deploys the `debezium/connect`
  3.0.0.Final worker, which bundles the PostgreSQL and MongoDB source plugins.
  Its REST API is internal except for the nginx ingress host
  `debezium-connect.localhost`.
- `local/docker-compose.source.yaml` starts the two Debezium connectors by making
  HTTP requests through that ingress. The Cassandra connector continues to
  run as a separate Compose service built from the Cassandra image. It shares
  Cassandra's network namespace and writes straight to Kafka. Cassandra has a
  1 GiB container cap; its 512 MiB heap is a development-only setting.
- Kafka retains its internal CFK listener for in-cluster components. Its
  external listener uses CFK port-based static routing through ingress-nginx:
  Cassandra CDC bootstraps at
  `k3d-data-platform-cluster-server-0:30092`, and nginx proxies TCP port 30092
  to Kafka's internal ClusterIP service. The existing `nginx` IngressClass
  continues to serve HTTP UIs; Kafka's binary protocol uses nginx's separate
  TCP-services ConfigMap and does not use an HTTP Ingress resource.
- The three raw topics are `raw.public.green_taxi`,
  `raw.datasource3.fhvhv_taxi`, and `raw.default.yellow_taxi`, matching each
  connector's database/schema or keyspace/table topic naming.

Applying this change to the existing local cluster rolled the single Kafka
broker and briefly interrupted Kafka. CFK documentation advises against
changing external access modes after deployment, so treat this as a local
single-broker migration rather than a repeatable production upgrade. The Kafka
CR's manual-roll annotation is unique to this listener configuration and
should be changed when intentionally requesting another controlled roll.
Compose's external Docker network must be present, and the Cassandra container
joins both it and the k3d Docker network so it can resolve the advertised
broker hostname and reach nginx's TCP NodePort.

## Database reachability and credentials

Copy `.env.example` to `.env` and fill the existing PostgreSQL values. Set
`K8S_SOURCE_DB_HOST` to the host's LAN address reachable from Kubernetes pods
and Compose containers (the checked host currently uses `192.168.2.21`).
PostgreSQL and MongoDB publish ports 10001 and 27017 on that host address. The
Mongo replica-set init service advertises the same address so the Kubernetes
MongoDB connector can follow the replica-set member address. Update the value
if the host's address changes.

No credentials are committed in the Kubernetes resources or Helm values. The
Compose submitter reads PostgreSQL credentials from `.env` and sends them in
the Kafka Connect REST request. Kafka Connect stores connector configuration
in its Kafka config topic, which is not encrypted by this development setup;
the REST endpoint is also unauthenticated HTTP, consistent with the current
Compose plaintext configuration. Keep nginx ingress and its Kafka TCP
NodePort on a trusted local network. Before wider exposure, add authentication/TLS and
configure Kafka Connect's secret config provider.

## Deploy

Review the cluster target and chart before deployment:

```bash
kubectl config current-context
kubectl get namespace message-queue-ns nginx-ingress
kubectl get ingressclass nginx
kubectl get storageclass local-path
helm repo add debezium https://charts.debezium.io
helm repo update debezium
helm show chart debezium/debezium-operator --version 3.7.1
```

Install the chart, then apply the resource patch and deploy the worker and
ingress. The pinned upstream chart does not expose resource fields, so the
separate patch applies the operator's 100m/256Mi requests and 500m/512Mi
limits.

```bash
helm upgrade --install debezium-operator debezium/debezium-operator \
  --version 3.7.1 \
  --namespace message-queue-ns --create-namespace \
  --values helm/debezium/operator-values.yaml \
  --wait --timeout 5m
kubectl apply -f helm/debezium/operator-resources.yaml
kubectl apply -f helm/debezium/connect-and-ingress.yaml
kubectl apply -f helm/confluent/platform.yaml
kubectl apply -f helm/confluent/ingress.yaml
kubectl apply -f helm/debezium/topics.yaml
```

Once the Debezium Connect worker is Ready and `.env` has the database values,
start the sources and generators:

```bash
docker compose --project-directory . -f local/docker-compose.source.yaml up -d --build
kubectl get pods -n message-queue-ns
kubectl get kafkatopics -n message-queue-ns
curl -H 'Host: debezium-connect.localhost' http://localhost:8080/connectors
```

The Compose submitter registers `source-postgres-green-taxi` and
`source-mongodb-fhvhv-taxi` through nginx. The Cassandra process uses the
external Kafka bootstrap address above. Check connector task status and topic
contents in Control Center at `http://control-center.localhost:8080` or with
the Kafka CLI in the broker pod.

## Sizing and behavior notes

The Kubernetes Connect worker requests 500m CPU and 768 MiB RAM, with limits
of 2 CPU and 1280 MiB RAM. Its JVM heap starts at 128 MiB and can grow to
512 MiB. The lightweight operator is 100m/256Mi
requested and 500m/512Mi limited. These are development starting points and
should be reviewed against the data volume and available cluster capacity.
Both use one replica. Kafka Connect's config, offsets, and status use
single-replica Kafka topics, matching the one-broker cluster.

The source Compose file now initializes/reconfigures MongoDB's single-member
replica set to use `K8S_SOURCE_DB_HOST`. PostgreSQL logical WAL is retained.
The Cassandra generator preserves an existing table by default. Set
`RESET_CASSANDRA_TABLE=true` in `.env` only when intentionally resetting it.
The Cassandra producer's existing `raw` prefix is retained; direct publishing
uses nginx's Kafka TCP NodePort (`k3d-data-platform-cluster-server-0:30092`).
The upstream Debezium operator currently has no `DebeziumServer`
custom resource in this stack because the Cassandra connector is a separate
Compose service and PostgreSQL/MongoDB are managed through the Connect REST API.

## Local validation

```bash
helm template debezium-operator debezium/debezium-operator \
  --version 3.7.1 --namespace message-queue-ns \
  --values helm/debezium/operator-values.yaml
kubectl apply --dry-run=server -f helm/debezium/operator-resources.yaml
kubectl apply --dry-run=server -f helm/debezium/connect-and-ingress.yaml
kubectl apply --dry-run=server -f helm/debezium/topics.yaml
docker compose --project-directory . -f local/docker-compose.source.yaml config --quiet
```
