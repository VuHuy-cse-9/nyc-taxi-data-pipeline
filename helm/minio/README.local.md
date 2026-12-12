# MinIO on k3d

This installs the [community MinIO Helm chart](https://github.com/minio/minio/tree/master/helm/minio)
`minio/minio` version `5.4.0` in the `storage-lakehouse` namespace. The chart repository is archived upstream;
the chart is still available from `https://charts.min.io/`. MinIO recommends
its Kubernetes Operator for production deployments.

Before installing on a new k3d cluster, make sure the pinned server image is
available to its containerd runtime (the registry no longer serves this
Docker Hub tag):

```bash
k3d image import minio/minio:RELEASE.2025-01-20T14-49-07Z-cpuv1 \
  -c data-platform-cluster
```

The release uses one standalone MinIO pod with a 50 GiB `local-path` PVC,
creates the `data-lake` and `data-warehouse` buckets, and publishes the S3 API
and console through the existing `nginx` IngressClass. The server image is the
same pinned Docker Hub image used by the Compose deployment. The chart's default
Quay server and client pulls return 401 in this cluster; the values pin a
third-party GHCR MinIO Client image for the chart's post-install job. Update the
node address in `values-k3d.yaml` if the k3d node address or ingress NodePort
changes.

Create the namespace and a credentials Secret with `rootUser` and
`rootPassword` keys, then install the chart:

```bash
helm repo add minio https://charts.min.io/
helm repo update minio
kubectl create namespace storage-lakehouse --dry-run=client -o yaml | kubectl apply -f -
kubectl -n storage-lakehouse create secret generic minio-root-credentials \
  --from-literal=rootUser="$MINIO_ACCESS_KEY" \
  --from-literal=rootPassword="$MINIO_SECRET_KEY" \
  --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install minio minio/minio --version 5.4.0 \
  --namespace storage-lakehouse --values helm/minio/values-k3d.yaml \
  --wait --timeout 10m
```

Airflow batch pods use `minio.storage-lakehouse.svc.cluster.local:9000`.
Spark Connect runs in Kubernetes and uses the same internal Service endpoint.
Its MinIO credentials are copied into the `spark` namespace by the
[Spark Operator deployment guide](../spark-kubernetes-operator/README.md). The
API is available at
`http://minio.172.18.0.3.nip.io:32219` and the console at
`http://minio-console.172.18.0.3.nip.io:32219` from a network that can route
to the k3d node.

The chart deploys empty storage. Existing Compose MinIO objects are not copied
automatically; preserve or migrate those objects before removing their volume
if they are needed.
