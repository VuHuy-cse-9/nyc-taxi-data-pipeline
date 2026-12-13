# Flink Kubernetes Operator and taxi stream jobs

This wrapper installs Apache Flink Kubernetes Operator 1.16.0 from the
vendored upstream chart in `charts/flink-kubernetes-operator` and manages four
Flink 2.2 PyFlink applications. Keep the image and job list in `values.yaml`
aligned with the streaming code under `src/online_pipeline/stream_engine/`.

## Local cluster contract

- Context: `k3d-data-platform-cluster`; release/namespace: `taxi-streaming` / `computing-ns`.
- Kafka: `kafka.message-queue-ns.svc.cluster.local:9071`; Schema Registry:
  `schemaregistry.message-queue-ns.svc.cluster.local:8081`.
- The application reads raw CDC topics, writes `clean.fhvhv_taxi`,
  `clean.green_taxi`, `clean.yellow_taxi`, and then writes `online-feature`.
- Kubernetes pulls the PyFlink image from Harbor at
  `harbor.code-repository.services.local:5000/nyc-data-platform/online-flink-k8s`; each job pod needs
  `harbor-image-pull` in the `computing-ns` namespace.
- The feature job UI uses the existing `nginx` IngressClass at
  `http://flink.localhost:8080`.

Build and push the streaming image from the repository root, then upgrade with
`helm/flink-operator/README.md` commands. To inspect the live jobs:

```bash
kubectl config current-context
kubectl get flinkdeployments,pods,ingress -n computing-ns
kubectl logs -n computing-ns deploy/preprocess-green --tail=100
curl -H 'Host: flink.localhost' http://localhost:8080/overview
```

Kafka bootstrap and Schema Registry host/port are overridable through Helm
values. Keep the topic contracts and parser format aligned with the live Kafka
Connect serializers; Green Taxi's current raw topic is Connect JSON. Do not
commit broker credentials or generated JAR/image artifacts.
