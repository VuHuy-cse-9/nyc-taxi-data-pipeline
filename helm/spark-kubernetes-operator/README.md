# Apache Spark Kubernetes Operator

The upstream Apache Spark Kubernetes Operator Helm chart is vendored here at
chart `1.9.0` / operator `1.1.0`. The local deployment uses Spark `4.0.2`,
matching `src/offline_pipeline/batch_engine/spark/Dockerfile`.

## Deploy

The current k3d deployment uses the locally built Spark image. Import it into
the cluster before applying the Spark resources:

```bash
k3d image import localhost:5000/nyc-data-platform/offline-spark:1.8 \
  --cluster data-platform-cluster
helm upgrade --install spark-operator helm/spark-kubernetes-operator \
  --namespace spark --create-namespace \
  --values helm/spark-kubernetes-operator/values-k3d.yaml \
  --wait --timeout 5m
```

The Spark Connect driver and executor pods need MinIO's root credential Secret
in their namespace. Copy the existing Secret without printing its values:

```bash
kubectl get secret minio-root-credentials -n storage-lakehouse -o json \
  | python3 -c 'import json,sys; s=json.load(sys.stdin); s["metadata"]["namespace"]="spark"; s["metadata"]["resourceVersion"]=""; s["metadata"].pop("uid",None); s["metadata"].pop("creationTimestamp",None); print(json.dumps(s))' \
  | kubectl apply -f -
kubectl apply -f helm/spark-kubernetes-operator/spark-cluster.yaml
kubectl apply -f helm/spark-kubernetes-operator/spark-connect.yaml
kubectl apply -f helm/spark-kubernetes-operator/spark-connect-service.yaml
```

The Spark Connect server uses the standalone master and worker managed by the
operator. Its service is internal to Kubernetes at
`sc://spark-connect.spark.svc.cluster.local:15002`. From a workstation, use
`kubectl -n spark port-forward service/spark-connect 15002:15002` and connect to
`sc://localhost:15002`.

The deployment mirrors the Compose resource settings: one master (0.5 CPU / 1
GiB), one worker (500m CPU request / 3 CPU limit / 5 GiB, Spark worker set to 4
cores / 4 GiB), and one Connect driver (1.5 CPU / 2.5 GiB) with one 3-core / 3
GiB executor. The worker request is lower than its limit to fit the current
single-node cluster's existing CPU reservations.
The Spark Connect service remains `ClusterIP`; no ingress or external
authentication is configured.

## Check status

```bash
kubectl -n spark get sparkcluster,sparkapp,pods,svc
kubectl -n spark logs spark-connect-0-driver -c spark-kubernetes-driver
```

The chart requires Kubernetes 1.35 or newer. Spark cluster and Connect resources
use the custom image imported into k3d above; rebuild and re-import it if the
Spark Dockerfile or bundled connector JARs change.
