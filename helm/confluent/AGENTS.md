# Confluent Platform resources on k3d

This directory contains CFK custom resources and ingress/topic manifests; it
is a Helm deployment set, not a standalone chart. The CFK release is
`confluent-operator` in namespace `message-queue-ns`, pinned at 0.2038.1 / CFK 3.4.0.
The platform resources deploy single-replica Confluent 7.9.2 services with
local-path storage and replication factor one.

## Local service contract

- Context: `k3d-data-platform-cluster`; IngressClass: `nginx`.
- Kafka in-cluster bootstrap: `kafka.message-queue-ns.svc.cluster.local:9071`.
- Schema Registry: `http://schemaregistry.message-queue-ns.svc.cluster.local:8081`.
- Control Center, Schema Registry, Kafka Connect, and Debezium UI use
  `*.localhost:8080` routes documented in `README.md`.
- Raw topics include `raw.public.green_taxi`,
  `raw.datasource3.fhvhv_taxi`, and `raw.default.yellow_taxi`.
- The `connect` worker image is in Harbor and pulls with the
  `harbor-image-pull` Secret in `confluent`.
- The online feature JDBC sink writes to
  `datamart-postgres.storage-ns.svc.cluster.local:5432`.

Install/update the operator first, then apply `platform.yaml`, wait for CFK
reconciliation, and apply `topics.yaml`, `ingress.yaml`, and `debezium-ui.yaml`
in the order in `README.md`. Check context and IngressClass before applying:

```bash
kubectl config current-context
helm upgrade --install confluent-operator confluentinc/confluent-for-kubernetes \
  --version 0.2038.1 -n message-queue-ns --create-namespace \
  --set imagePullSecretRef='' --wait --timeout 10m
kubectl get pods -n message-queue-ns
```

Kafka's binary protocol uses ingress-nginx TCP stream proxying on port 30092;
it is not HTTP traffic and does not use an HTTP Ingress resource. Keep the CFK
internal listener for in-cluster clients. This is a single-broker, plaintext
development topology; do not treat its local disks or replication settings as
production durability.
