# Datamart PostgreSQL chart

This is the vendored `postgres/postgres` chart with local health probes and
Secret-backed environment variables. The live release is `datamart` in
namespace `data-platform`; the profile runs PostgreSQL 17 with one 10Gi
`local-path` PVC. Its ClusterIP service is
`datamart-postgres.data-platform.svc.cluster.local:5432`.

The Secret `datamart-postgres-auth` supplies database credentials. Keep the
ignored `datamart-postgres-secret.yaml` private; do not commit it or print its
contents. `README.md` describes how to recreate the Secret and install/update
the release.

`online_feature.sql` creates the upsert target for the Kafka Connect sink. The
connector's table schema and primary key must stay aligned with the Flink
`online-feature` topic.

```bash
kubectl config current-context
kubectl get storageclass local-path
kubectl apply -f helm/postgres/datamart-postgres-secret.yaml
helm upgrade --install datamart helm/postgres -n data-platform \
  -f helm/postgres/values-k3d.yaml --wait --timeout 10m
kubectl get pods,pvc,svc -n data-platform
```

This PVC is node-local, non-HA, and has a Delete reclaim policy. Back up its
data before uninstalling or replacing the cluster. Keep the PostgreSQL major
version aligned with the Compose datamart.
