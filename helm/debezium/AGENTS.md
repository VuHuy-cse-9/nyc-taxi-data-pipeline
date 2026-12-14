# Debezium sources on local k3d

This directory combines the Debezium operator chart settings with a
Kafka Connect worker and ingress resources. The upstream operator release is
`debezium-operator` in namespace `message-queue-ns`, chart version 3.7.1. The worker
is stateless; its connector offsets and configs live in Kafka.

## Local traffic

- Context: `k3d-data-platform-cluster`; ingress class: `nginx`.
- Connect REST endpoint: `http://debezium-connect.localhost:8080/connectors`.
- Kafka Connect uses the CFK internal listener in namespace `message-queue-ns`.
- The Cassandra Compose source reaches Kafka through ingress-nginx TCP
  port/NodePort `30092`; PostgreSQL
  and MongoDB sources use the local ingress and endpoints in `.env`.
- Source topics are `raw.public.green_taxi`,
  `raw.datasource3.fhvhv_taxi`, and `raw.default.yellow_taxi`.

Use the installation order in `README.md`: install the operator, apply its
resource settings, deploy the Connect worker, then ensure CFK topics and
ingress are ready before starting `local/docker-compose.source.yaml`.

```bash
kubectl config current-context
helm upgrade --install debezium-operator debezium/debezium-operator \
  --version 3.7.1 -n message-queue-ns --create-namespace \
  -f helm/debezium/operator-values.yaml --wait --timeout 5m
kubectl apply -f helm/debezium/operator-resources.yaml
kubectl apply -f helm/debezium/connect-and-ingress.yaml
kubectl get pods,ingress -n message-queue-ns
```

Connector registration uses credentials from the ignored root `.env`; keep
them out of manifests and terminal logs. The local REST ingress is unauthenticated
HTTP, so keep it on the trusted developer network. Follow `README.md` for
source startup and connector status checks.
