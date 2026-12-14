# Airflow on k3d

This directory contains the upstream Apache Airflow Helm chart pinned to chart
1.19.0 / Airflow 3.1.7 and the local k3d overrides in `values-k3d.yaml`. This
matches the Airflow version and FAB auth manager used by
`local/docker-compose.offline.yaml`. The Kubernetes deployment uses
`KubernetesExecutor`; task pods use the Airflow image, while the Kubernetes DAG
variants launch batch work in the Harbor batch-processor image with
`KubernetesPodOperator`.

## Prerequisites

- Kubernetes 1.30 or newer and Helm 3.10 or newer, as required by this chart
  release.
- k3d's `local-path` StorageClass and the `nginx` IngressClass are available.
- The `airflow-dags` PVC is created by the Helm chart and mounted at
  `/opt/airflow/dags`. Jenkins DAG-sync agents mount the same PVC in the
  `orchestrator-ns` namespace; see [`DAG_SYNC.md`](../../DAG_SYNC.md).
- Create a registry pull secret named `harbor-image-pull` in the `orchestrator-ns`
  namespace, keyed to `HARBOR_K3D_REGISTRY` in the root `.env`. This is the
  k3d Docker network gateway address from `helm/harbor-proxy/registries-k3d.yaml`,
  which routes pulls to the host's HTTP Harbor registry. The same secret is
  used by batch task pods.
- The Feast materialization DAG reads `HARBOR_REGISTRY` from the
  `airflow-registry-config` ConfigMap. Create or refresh this ConfigMap from
  the root `.env` before upgrading the Airflow release.
- Set Airflow Variables for the cross-stack endpoints and credentials:
  `BATCH_PROCESSOR_IMAGE` (for example
  `${HARBOR_K3D_REGISTRY}/nyc-data-platform/offline-batch-processor:1.42`),
  `SPARK_REMOTE` and `DASHBOARD_TABLE`. Set `SPARK_REMOTE` to
  `sc://spark-connect.computing-ns.svc.cluster.local:15002` for the Spark Connect
  Service in Kubernetes.
- Configure an Airflow connection named `dashboard_airflow_api` for the
  Kubernetes dashboard sensors. Use connection type HTTP and set Host to
  `http://airflow-api-server.orchestrator-ns.svc.cluster.local:8080` (including
  the scheme and port). Set Login and Password to a dedicated FAB user's
  credentials. Give its role read access to `DAG Runs`, `Task Instances`, and
  the three DAG resources `DAG:green_taxi_k8s_dag`,
  `DAG:yellow_taxi_k8s_dag`, and `DAG:fhvhv_taxi_k8s_dag`. Store the
  password in the Airflow connection or a configured secrets backend.
- Sync MinIO credentials before publishing the Kubernetes taxi DAGs and the
  Team A dashboard DAG. Give a dedicated Airflow Universal Auth identity read
  access to `minio_access_key` and `minio_secret_key` in
  `data-platform-storage-vs-z0`,
  environment `dev`, path `/`. Use that identity's Universal Auth Client ID
  and a client secret with no use limit. With the Infisical operator watching
  `orchestrator-ns`, run from the repository root:

  ```bash
  ./helm/infisical/airflow/configure-auth.sh
  kubectl -n orchestrator-ns wait --for=condition=secrets.infisical.com/LastReconcileStatus \
    infisicalstaticsecret/minio-credentials --timeout=120s
  ```

  The operator populates `airflow-minio-credentials`. The taxi batch pods
  and dashboard aggregation pod read the credentials and endpoint at startup.
  The target Secret includes the in-cluster MinIO host and port. Publish the updated DAGs
  through Jenkins after the sync succeeds. The Compose DAGs keep their own
  configuration.
- Give Airflow's Infisical identity read access to the PostgreSQL database,
  port, username, and password keys in the same project. The helper also syncs
  `airflow-datamart-credentials`. Before publishing the Feast and dashboard
  DAGs, confirm the datamart sync succeeded:

  ```bash
  kubectl -n orchestrator-ns wait --for=condition=secrets.infisical.com/LastReconcileStatus \
    infisicalstaticsecret/datamart-credentials --timeout=120s
  ```

  The dashboard tasks use the Secret for PostgreSQL connections and Spark
  JDBC writes. The materialization pod constructs its Feast registry URL from
  the Secret when it starts.

The Compose DAGs use `DockerOperator` and remain in the original DAG directory.
The k3d deployment loads pod-based variants from the DAG PVC. Jenkins checks
out and validates code, then publishes it through a build agent in the
`orchestrator-ns` namespace. Airflow discovers updates without an image rollout or
ConfigMap refresh.

Spark runs in Kubernetes through the chart and manifests in
`helm/spark-kubernetes-operator/README.md`. Install MinIO as described in
`helm/minio/README.md`, then install the operator and apply the Spark resources
using that guide. Infisical syncs Spark's MinIO credentials to its namespace.

Airflow task pods connect to `spark-connect.computing-ns.svc.cluster.local:15002`.
Spark uses `hive-metastore.computing-ns.svc.cluster.local:9083` and
`datamart-postgres.storage-ns.svc.cluster.local:5432`; Kubernetes Service
DNS names are available to Spark pods directly. For workstation access, run
`kubectl -n computing-ns port-forward service/spark-connect 15002:15002` and connect to
`sc://localhost:15002`.

## Install

The upstream chart was checked out from its tagged Apache Airflow source because
the Apache chart archive endpoint timed out from this environment. To refresh it
later, use the official repo and keep the chart and Airflow versions paired:

```bash
helm repo add apache-airflow https://airflow.apache.org
helm repo update apache-airflow
helm pull apache-airflow/airflow --version 1.19.0 --untar --untardir helm
```

The chart's PostgreSQL subchart is enabled for a first k3d deployment. Airflow
and PostgreSQL read their credentials and encryption keys from the
`airflow-runtime-secrets` Kubernetes Secret. Keep it out of Git and manage it
through your approved secret-management process. For the bundled database, use
`airflow-postgresql.orchestrator-ns.svc.cluster.local` as the host in the metadata
connection URL. A production setup should use
an externally managed PostgreSQL. The chart's built-in PostgreSQL is not a
production HA database.

Install/update into the `orchestrator-ns` namespace with:

```bash
set -a
source .env
set +a
kubectl -n orchestrator-ns create configmap airflow-registry-config \
  --from-literal="HARBOR_REGISTRY=${HARBOR_K3D_REGISTRY}" \
  --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install airflow ./helm/airflow \
  --namespace orchestrator-ns --create-namespace \
  --values ./helm/airflow/values-k3d.yaml
```

Open the UI at `http://airflow.localhost:8080` when using the repository's k3d
NGINX ingress port mapping. The chart creates a new metadata database; it does
not migrate the metadata database from Docker Compose.

Example Harbor pull-secret setup (use your Harbor account; keep its password out
of this repository):

```bash
set -a
source .env
set +a
kubectl create namespace orchestrator-ns --dry-run=client -o yaml | kubectl apply -f -
kubectl -n orchestrator-ns create secret docker-registry harbor-image-pull \
  --docker-server="${HARBOR_K3D_REGISTRY}" \
  --docker-username=YOUR_HARBOR_USERNAME \
  --docker-password=YOUR_HARBOR_PASSWORD
```

## Build image for Airflow tasks

The Jenkins batch pipeline pushes versioned images to the Harbor
`nyc-data-platform` project. Set `BATCH_PROCESSOR_IMAGE` to the pushed tag;
avoid `latest` so task runs are repeatable. The Airflow task pods need the
Harbor pull secret in their namespace and must be able to reach MinIO,
Spark Connect, Hive Metastore, and the datamart database over the network.
