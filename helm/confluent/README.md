# Confluent Platform on Kubernetes with CFK

This directory contains CFK-managed resources for the single-broker
ZooKeeper-based Confluent Platform 7.9.2 stack in `local/docker-compose.stream.yaml`.
It follows this repository's convention of installing the upstream chart from
its Helm repository and keeping environment resources beside deployment
instructions. CFK 3.4.0 supports Confluent Platform 7.9.x. The operator chart
is sourced from `https://packages.confluent.io/helm`; it is not vendored here.

## Cluster inspected

The active context when these instructions were prepared was
`k3d-data-platform-cluster`; the kubeconfig has no namespace override. The
`message-queue-ns` namespace is active. Its default StorageClass is
`local-path` (`WaitForFirstConsumer`, reclaim policy `Delete`, no volume
expansion). The nginx controller is running in `nginx-ingress`, and its
IngressClass is `nginx`. The resources below target the dedicated `message-queue-ns`
namespace and use `local-path` explicitly for stateful components.

`local-path` is node-local, non-HA, non-expandable storage with a Delete reclaim
policy. It matches this single-node local k3d cluster; replace it with durable
block storage and review reclaim/backup policies before using a multi-node or
production cluster.

## Deploy

Check the target before running any install command:

```bash
kubectl config current-context
kubectl config view --minify -o jsonpath='{..namespace}'
kubectl get storageclass local-path
kubectl get ingressclass nginx
```

Add the official chart repository and install the pinned CFK operator version.
The namespace is shared by the operator and the component custom resources.

```bash
helm repo add confluentinc https://packages.confluent.io/helm
helm repo update confluentinc
kubectl create namespace message-queue-ns
helm upgrade --install confluent-operator \
  confluentinc/confluent-for-kubernetes \
  --version 0.2038.1 \
  --namespace message-queue-ns \
  --set imagePullSecretRef='' \
  --wait --timeout 10m
kubectl get pods -n message-queue-ns
```

After the operator is ready, create the Confluent resources in dependency
order. CFK manages ZooKeeper, Kafka, Schema Registry, Kafka Connect, and Control
Center. Kafka topics replace the Compose one-shot topic initializer.

```bash
kubectl apply -f helm/confluent/platform.yaml
# Wait for ZooKeeper, Kafka, Schema Registry, Connect, and Control Center to be
# reconciled before applying topics; inspect with `kubectl get confluent
# -n message-queue-ns` or the individual resource kinds.
kubectl apply -f helm/confluent/topics.yaml
kubectl apply -f helm/confluent/ingress.yaml
kubectl apply -f helm/confluent/debezium-ui.yaml
```

The HTTP endpoints use the existing nginx IngressClass. With the project's k3d
port mapping, they are available at `http://control-center.localhost:8080`,
`http://schema-registry.localhost:8080`,
`http://kafka-connect.localhost:8080`,
`http://debezium-ui.localhost:8080`. Kafka broker traffic stays on CFK's
internal service for in-cluster components. Compose's Cassandra CDC producer
uses ingress-nginx TCP port `30092`, which forwards to Kafka's internal
ClusterIP service; Kafka binary traffic does not use HTTP ingress. The ingress
endpoints are unauthenticated HTTP, matching Compose's plaintext setup. Keep
them reachable only from a trusted local network, or add TLS and authentication
before exposing them outside the developer cluster.

## Compose mapping and differences

| Compose service / setting | Kubernetes resource or handling |
| --- | --- |
| `zookeeper` 7.9.2; client port 2181; tick 2000 ms | CFK `Zookeeper` 7.9.2, one replica, internal service. CFK defaults are used for the remaining server settings. |
| `broker` `cp-server:7.9.2`; broker id 1; replication factors 1; metrics reporter enabled | CFK `Kafka` 7.9.2, one replica, ZooKeeper dependency, metric reporter, and single-replica topic/log overrides. Broker identity is assigned by CFK. |
| `schema-registry` 7.9.2 on 8081 | CFK `SchemaRegistry`, internal service plus nginx ingress. It uses Kafka through the CFK-managed internal listener. |
| `connect` 7.9.2, JSON converters, schemas enabled, worker topics, plugin path `/etc/kafka-connect/jars` | CFK `Connect`; worker settings are retained. `Dockerfile.kafka-connect-jdbc` packages the ignored local Confluent JDBC sink and PostgreSQL driver JARs so the existing `online-feature-sink` configuration can run in Kubernetes. |
| `control-center` 7.9.2; Connect and Schema Registry links; replication factor 1 | CFK `ControlCenter`, internal dependencies, persistent volume, and nginx ingress. |
| `kafka-clean-topic-init` | Three CFK `KafkaTopic` resources with one partition and one replica. |
| `debezium` Connect 3.0.0.Final and `debezium-ui` 2.2 | The official Debezium Server operator chart, the Connect 3.0.0.Final worker, and the nginx REST ingress are described in `helm/debezium/`. The Connect worker contains PostgreSQL and MongoDB plugins; source connector registration is performed by `local/docker-compose.source.yaml`. The UI remains a separate Deployment in `message-queue-ns`. |
| Published ports 9092/9101, 8081, 8083, 8084, 9021 | HTTP services use nginx ingress where appropriate. Kafka binary traffic uses the internal listener for Kubernetes components and nginx TCP port/NodePort 30092 for the Cassandra Compose producer. |

Compose uses plaintext listeners. CFK's managed internal listener and
component-to-component connections use CFK's internal service configuration;
review the generated listener and TLS settings for the selected CFK version
before connecting non-CFK clients. No passwords, certificates, or registry
credentials are stored in these manifests. The Compose stack itself has no
broker authentication or TLS credentials configured.

## Sizing and persistence assumptions

Requests and limits are initial development-cluster estimates, not copied from
Compose because Compose specifies no resource limits. They are intentionally
small for the single-broker project setup; benchmark under the expected
ingestion and Control Center load and increase them if JVM memory or CPU
pressure appears. Current JVM and container memory settings are:

| Service | JVM `Xms` / `Xmx` | Request | Limit |
| --- | --- | --- | --- |
| Kafka | 768 / 768 MiB | 1536 MiB | 3 GiB |
| Kafka Connect | 512 / 768 MiB | 1280 MiB | 2 GiB |
| Debezium Connect (scaled to zero by default) | 512 / 768 MiB | 1280 MiB | 2 GiB |
| Control Center | 512 / 768 MiB | 1280 MiB | 2560 MiB |
| Schema Registry | 256 / 384 MiB | 384 MiB | 768 MiB |

PostgreSQL and MongoDB CDC use `message-queue-ns/debezium-connect`. Debezium UI
connects to that worker.
| ZooKeeper | 256 / 384 MiB | 384 MiB | 768 MiB |

These reduced heaps target the current local development workload. Increase
them if snapshots, connector counts, retained metrics, or throughput grow.
CFK's init container has its own operator-defined resource allocation.
ZooKeeper gets 2Gi each for data and logs, Kafka 10Gi, and Control Center 2Gi.
Schema Registry and Connect keep durable state in Kafka and do not receive
PVCs. This is not a production HA topology: one ZooKeeper, one broker, one
Connect worker, local-path disks, and replication factor one provide no
node-level resilience.

To add the existing Debezium plugins to the CFK-compatible worker image, run
from the repository root after restoring the ignored local plugin directory:

```bash
docker build -f helm/confluent/Dockerfile.debezium-connect \
  -t YOUR_REGISTRY/nyc-data-platform/debezium-connect:7.9.2 .
docker push YOUR_REGISTRY/nyc-data-platform/debezium-connect:7.9.2
```

Then set `spec.image.application` on the `debezium` Connect resource to that
image and configure a namespace image pull secret when the registry is private.

Build and push the custom Confluent Connect image used by the `connect` worker
to Harbor from the repository root after restoring the ignored JDBC plugin
artifacts:

```bash
set -a
source .env
set +a
docker build -f helm/confluent/Dockerfile.kafka-connect-jdbc \
  -t "${HARBOR_REGISTRY}/nyc-data-platform/nyc-taxi-cp-server-connect:7.9.2-jdbc" .
docker push "${HARBOR_REGISTRY}/nyc-data-platform/nyc-taxi-cp-server-connect:7.9.2-jdbc"
# Copy the existing Harbor pull secret into Connect's namespace.
kubectl get secret harbor-image-pull -n computing-ns -o json \
  | jq '.metadata.namespace="message-queue-ns" | del(.metadata.resourceVersion,.metadata.uid,.metadata.creationTimestamp,.metadata.managedFields)' \
  | kubectl apply -f -
kubectl apply -f helm/confluent/platform.yaml
kubectl apply -f helm/confluent/topics.yaml
```

Before deploying the `connect` worker, give its own Infisical Universal Auth
identity read access to the PostgreSQL database, port, username, and password keys in
`data-platform-storage-vs-z0` / `dev`. Ensure the Infisical operator watches `message-queue-ns`,
then run:

```bash
./helm/infisical/kafka-connect/configure-auth.sh
kubectl -n message-queue-ns wait --for=condition=secrets.infisical.com/LastReconcileStatus \
  infisicalstaticsecret/datamart-credentials --timeout=120s
kubectl apply -f helm/confluent/platform.yaml -l app.kubernetes.io/component=online-feature-connect
kubectl -n message-queue-ns rollout status statefulset/connect --timeout=180s
```

The worker injects the synced keys from `connect-datamart-credentials`.
For an existing Compose deployment, resubmit just the sink after the worker
is ready:

```bash
docker compose --project-directory . -f local/docker-compose.source.yaml \
  run --build --no-deps --rm online_feature_sink_connector
```

Kafka Connect resolves the connector's config provider references on the
worker. After a credential change, restart the worker so the new environment
values are loaded.

Create the target table in the Kubernetes datamart, then start the source
Compose stack. Its one-shot `online_feature_sink_connector` service registers
or updates the JDBC sink through `http://kafka-connect.localhost:8080`. The
connector uses the synced endpoint. The current service is
`datamart-postgres.storage-ns.svc.cluster.local:5432`; it unwraps the
Flink-produced `payload` and inserts its feature columns into the existing
`public.online_feature` table. For a new connector, Kafka's normal `latest`
offset reset avoids replaying the topic into the existing rows. This matches
the current table contract, which has timestamp columns
for `window_start` and `window_end` and no key column.

```bash
kubectl exec -i -n storage-ns datamart-postgres-0 -- sh -lc \
  'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
  < helm/postgres/online_feature.sql
docker compose --project-directory . -f local/docker-compose.source.yaml up -d
curl -H 'Host: kafka-connect.localhost' \
  http://localhost:8080/connectors/online-feature-sink/status
kubectl exec -n storage-ns datamart-postgres-0 -- sh -lc \
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT count(*) FROM online_feature"'
```

Keep datamart credentials in the ignored `.env`. Kafka Connect stores the
connector configuration in its Kafka config topic, which is plaintext in this
local development setup.

Check the registered connector and its source topic with:

```bash
curl -H 'Host: kafka-connect.localhost' \
  http://localhost:8080/connectors/online-feature-sink/status
kubectl exec -n message-queue-ns kafka-0 -- bash -lc \
  'kafka-get-offsets --bootstrap-server kafka.message-queue-ns.svc.cluster.local:9071 --topic online-feature --time -1'
```

To use Harbor/private images, create an image pull secret in `message-queue-ns` and
reference it using CFK's `spec.image.pullSecretRef`; do not commit credentials.
For secured Kafka or TLS ingress, create the required Kubernetes Secrets out of
band and configure CFK's security fields. The current Compose services do not
define credentials or certificates to migrate.

## Local validation

The operator must install the CRDs before Kubernetes can validate these custom
resources. After installing CFK, validate them without applying:

```bash
kubectl apply --dry-run=server -f helm/confluent/platform.yaml
kubectl apply --dry-run=server -f helm/confluent/topics.yaml
kubectl apply --dry-run=server -f helm/confluent/ingress.yaml
helm template confluent-operator confluentinc/confluent-for-kubernetes \
  --version 0.2038.1 --namespace message-queue-ns
```

Server-side dry-run requires a reachable cluster and installed CFK CRDs. The
platform resources are reconciled asynchronously, so apply ZooKeeper and Kafka
first and verify readiness before relying on dependent services.
