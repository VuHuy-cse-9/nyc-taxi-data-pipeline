# Hive Metastore chart notes

- Deploy this chart in `data-platform`; Trino refers to the service as
  `hive-metastore.data-platform.svc.cluster.local:9083`.
- The chart owns a separate PostgreSQL StatefulSet and local-path PVC. Do not
  remove the Compose metastore volume as part of a chart update.
- `create-secrets.sh` sources the root `.env`; never print or commit that file
  or generated Secret values.
- Compose Spark still uses the Compose `hive-metastore` service name. Keep the
  Compose deployment available until Spark is moved to Kubernetes too.

```bash
helm lint helm/hive-metastore -f helm/hive-metastore/values-k3d.yaml
helm template hive-metastore helm/hive-metastore \
  --namespace data-platform -f helm/hive-metastore/values-k3d.yaml
```
