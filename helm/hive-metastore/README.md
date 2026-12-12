# Hive Metastore on k3d

This chart deploys the Harbor-hosted Hive Metastore image and its PostgreSQL
backing database in the
`data-platform` namespace. Kubernetes Trino uses the ClusterIP service
`hive-metastore.data-platform.svc.cluster.local:9083`. PostgreSQL data is stored
on a 5 GiB `local-path` PVC.

The chart requires the `harbor-image-pull` Secret in `data-platform`, scoped
to the k3d host gateway registry at `172.18.0.1:5000`. It uses the Kubernetes
MinIO service at `minio.storage-lakehouse.svc.cluster.local:9000`; change
`metastore.s3Endpoint` in `values-k3d.yaml` if the object store endpoint
changes. Credentials are read
from the root `.env` and copied into the `hive-metastore-auth` Secret. The
Compose Hive Metastore remains available for the Compose Spark stack, whose
containers resolve `hive-metastore` on the Docker network.

Deploy the service before Trino:

```bash
./helm/hive-metastore/create-secrets.sh data-platform
helm upgrade --install hive-metastore helm/hive-metastore \
  --namespace data-platform \
  -f helm/hive-metastore/values-k3d.yaml \
  --wait --timeout 10m
helm lint helm/hive-metastore -f helm/hive-metastore/values-k3d.yaml
kubectl get pods,pvc,svc -n data-platform
```

To move an existing Compose metastore's catalog data, start its PostgreSQL
service and migrate the database after deploying this chart:

```bash
docker compose --project-directory . -f local/docker-compose.development.yaml up -d metastore_db
./helm/hive-metastore/migrate-compose-metastore.sh data-platform
```

The migration dumps the Compose database before pausing Hive Metastore, then
replaces the Kubernetes metastore database from that dump and starts Hive again.
It leaves the Compose data directory untouched. The Compose Hive service can
continue to serve the Compose Spark stack; Trino uses the Kubernetes service.
The metadata database PVC is node-local and non-HA.
