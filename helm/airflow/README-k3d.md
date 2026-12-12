# Airflow on k3d

This directory contains the upstream Apache Airflow Helm chart pinned to chart
1.19.0 / Airflow 3.1.7 and the local k3d overrides in `values-k3d.yaml`. This
matches the Airflow version and FAB auth manager used by
`docker-compose.offline.yaml`. The Kubernetes deployment uses
`KubernetesExecutor`; task pods use the Airflow image, while the Kubernetes DAG
variants launch batch work in the Harbor batch-processor image with
`KubernetesPodOperator`.

## Prerequisites

- Kubernetes 1.30 or newer and Helm 3.10 or newer, as required by this chart
  release.
- k3d's `local-path` StorageClass and the `nginx` IngressClass are available.
- The `airflow-kubernetes-dags` ConfigMap exists in the `airflow` namespace.
- The ConfigMap includes `feast_materialization_pod_dag.py`, and the Airflow
  pods mount it into the DAG folder. It materializes Feast data hourly.
- Create a registry pull secret named `harbor-image-pull` in the `airflow`
  namespace. This matches the Harbor endpoint used by the Jenkins k3d setup:
  `192.168.2.21:5000`. The same secret is used by batch task pods.
- Set Airflow Variables for the cross-stack endpoints and credentials:
  `BATCH_PROCESSOR_IMAGE` (for example
  `192.168.2.21:5000/nyc-data-platform/offline-batch-processor:1.42`),
  `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `SPARK_REMOTE`,
  `DATAMART_ENDPOINT`, `DATAMART_PORT`, `DATAMART_DB`, `DATAMART_USER`,
  `DATAMART_PASSWORD`, and `DASHBOARD_TABLE`. `SPARK_REMOTE` must point to the
  Compose Spark Connect endpoint as reachable from Kubernetes; the Compose-only
  hostname `spark-connect` will not resolve in the cluster.
- A `feast-runtime-credentials` Secret must exist in `airflow` so the Feast
  materialization task pod can read PostgreSQL credentials and the registry
  URL. Create or refresh it with
  `python3 helm/feast-api/scripts/sync-runtime-secret.py`.

The Compose DAGs use `DockerOperator` and remain in the original DAG directory.
The k3d deployment mounts `dags/kubernetes` from the local
`airflow-kubernetes-dags` ConfigMap, so it loads the pod-based variants without
Git credentials. Refresh the ConfigMap after changing these files and update
the chart values if a new file needs a dedicated subPath mount. For a
continuously synced deployment, configure git-sync with a Kubernetes Secret for
the private repository credentials.

Spark remains in Docker Compose in `docker-compose.spark.yaml`. Start the
offline data services first so the shared external `doan_nyc_network` exists,
install MinIO in Kubernetes as described in `helm/minio/README.md`, then start
the Hive Metastore and Spark separately:

```bash
docker compose -f docker-compose.offline.yaml up -d datamart_db
docker compose -f docker-compose.development.yaml up -d hive-metastore
docker compose -f docker-compose.spark.yaml up -d
```

Spark's master UI and Connect UI are published on host ports `18081` and
`14040`; Spark Connect itself is published on host port `15002`. Configure Airflow's
`SPARK_REMOTE` variable to an address reachable from the Kubernetes pods (for
this host, typically `sc://192.168.2.21:15002`), not the Compose-only service
name `spark-connect`. Set the Airflow MinIO access and secret keys to match
the Kubernetes Secret in `storage-lakehouse`. Kubernetes DAGs use the MinIO
Service DNS name directly. Hive Metastore and datamart endpoints must still
use addresses reachable from Spark; Compose service DNS names are not visible
inside Kubernetes.

## Install

The upstream chart was checked out from its tagged Apache Airflow source because
the Apache chart archive endpoint timed out from this environment. To refresh it
later, use the official repo and keep the chart and Airflow versions paired:

```bash
helm repo add apache-airflow https://airflow.apache.org
helm repo update apache-airflow
helm pull apache-airflow/airflow --version 1.19.0 --untar --untardir helm
```

The chart's PostgreSQL subchart is enabled for a first k3d deployment. Copy the
values file to the ignored local override and replace both `CHANGE_ME_*`
placeholders there. Do not put real passwords in the tracked values file. A
production setup should use an externally managed PostgreSQL and Kubernetes
Secrets for database and admin credentials. The chart's built-in PostgreSQL is
not a production HA database.

Install/update into the `airflow` namespace with:

```bash
cp ./helm/airflow/values-k3d.yaml ./helm/airflow/values-local.yaml
# Edit values-local.yaml and replace CHANGE_ME_DB_PASSWORD and
# CHANGE_ME_ADMIN_PASSWORD with private values.
helm upgrade --install airflow ./helm/airflow \
  --namespace airflow --create-namespace \
  --values ./helm/airflow/values-local.yaml
```

Open the UI at `http://airflow.localhost:8080` when using the repository's k3d
NGINX ingress port mapping. The chart creates a new metadata database; it does
not migrate the metadata database from Docker Compose.

Example Harbor pull-secret setup (use your Harbor account; keep its password out
of this repository):

```bash
kubectl create namespace airflow --dry-run=client -o yaml | kubectl apply -f -
kubectl -n airflow create secret docker-registry harbor-image-pull \
  --docker-server=192.168.2.21:5000 \
  --docker-username=YOUR_HARBOR_USERNAME \
  --docker-password=YOUR_HARBOR_PASSWORD
```

## Build image for Airflow tasks

The Jenkins batch pipeline pushes versioned images to the Harbor
`nyc-data-platform` project. Set `BATCH_PROCESSOR_IMAGE` to the pushed tag;
avoid `latest` so task runs are repeatable. The Airflow task pods need the
Harbor pull secret in their namespace and must be able to reach MinIO,
Spark Connect, Hive Metastore, and the datamart database over the network.
