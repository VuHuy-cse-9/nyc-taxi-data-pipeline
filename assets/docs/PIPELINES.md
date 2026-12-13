# Deploy the offline and online pipelines

Complete [cluster, ingress, Harbor, and Infisical setup](SETUP.md) first.
Use the `k3d-data-platform-cluster` context and run commands from the
repository root.

## 4. Deploy the offline pipeline

### Configure shared storage credentials

Create `.env` from the example once. Fill in the datamart, MinIO, Hive Metastore,
and source database credentials. Use Bash-compatible quoting because the
storage script sources this file and Compose reads it.

```bash
cp -n .env.example .env
```

| Variables | Values |
| --- | --- |
| `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` | Add both variables with your MinIO root credentials |
| `DATAMART_DB`, `DATAMART_USER`, `DATAMART_PASSWORD` | Database name, user, and password for datamart PostgreSQL |
| `METADATA_DB`, `METADATA_USER`, `METADATA_PASSWORD` | Database name, user, and password for Hive Metastore PostgreSQL |
| `DATASOURCE1_DB`, `DATASOURCE1_USER`, `DATASOURCE1_PASSWORD` | Values for the Compose Green Taxi PostgreSQL database |
| `K8S_SOURCE_DB_HOST` | LAN IP of the Docker host, reachable from k3d pods and Compose containers |
| `HARBOR_REGISTRY`, `HARBOR_K3D_REGISTRY` | `localhost:5000` for Docker pushes and `harbor.code-repository.services.local:5000` for cluster pulls |

Add the following keys at the root (`/`) of the same Infisical project and
`dev` environment you configured for registry pulls. Use the same values as
`.env` so consumers can authenticate against MinIO and PostgreSQL.

| Infisical key | Value |
| --- | --- |
| `minio_access_key`, `minio_secret_key` | `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY` |
| `postgres_golden_db`, `postgres_golden_user`, `postgres_golden_password` | `DATAMART_DB`, `DATAMART_USER`, `DATAMART_PASSWORD` |
| `postgres_golden_port` | `5432`, the Kubernetes datamart Service port |

Create dedicated Universal Auth machine identities for Spark, Airflow,
Kafka Connect, and Trino if you plan to use it. Grant read access to the
storage secrets each consumer uses. Give Spark access to the MinIO keys,
Airflow access to both sets, and Connect and Trino access to the datamart keys.
Use each identity's client ID and reusable client secret at its sync prompt.

### Build and push the offline images

```bash
export HARBOR_REGISTRY=localhost:5000
export BATCH_TAG=setup-1
scripts/setup/images/publish.sh offline
```

The script runs the following Docker builds and pushes using the repository
root as context. It also pulls the upstream Hive Metastore image and pushes
it under the repository name expected by the chart.

| Registry image under `nyc-data-platform` | Build or upstream source |
| --- | --- |
| `offline-batch-processor:$BATCH_TAG` | `src/offline_pipeline/batch_engine/Dockerfile` |
| `offline-spark:1.9` | `src/offline_pipeline/batch_engine/spark/Dockerfile` |
| `hive-metastore:3.1.3-e.15` | Upstream `starburstdata/hive:3.1.3-e.15` |

Verify all three tags in the Harbor project before deploying. Keep
`BATCH_TAG` set to the same value for the Airflow step.

### Deploy MinIO, PostgreSQL, and Hive Metastore

```bash
scripts/setup/pipelines/offline.sh storage
kubectl get pods,svc,pvc -n storage-ns
kubectl get pods,svc,pvc -n computing-ns
```

This installs the vendored MinIO and PostgreSQL charts in `storage-ns`,
initializes `public.online_feature`, and installs Hive Metastore and its
metadata database in `computing-ns`. In MinIO, verify the `data-lake` and
`data-warehouse` buckets. In PostgreSQL, verify the online table exists.

```bash
kubectl -n storage-ns exec datamart-postgres-0 -- sh -ec \
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dt public.online_feature"'
```

### Deploy Spark Operator, Spark cluster, and Spark Connect

Use Spark's Infisical identity at the prompt.

```bash
scripts/setup/foundation/sync-storage-secret.sh spark
scripts/setup/pipelines/offline.sh spark
kubectl get sparkclusters,sparkapplications,pods -n computing-ns
kubectl get endpointslices -n computing-ns -l kubernetes.io/service-name=spark-connect
```

The script pulls Spark from Harbor, gives it the image name used by the Spark
manifests, and imports it into k3d. The manifests use `imagePullPolicy: Never`
and require that exact image name in the node's local cache. The Spark
Operator reconciles the standalone cluster and Spark Connect application.
Wait for a running Spark worker and a ready Spark Connect endpoint before
triggering a batch run.
[Spark workloads and configuration](../../helm/spark-kubernetes-operator/README.md)

### Deploy Airflow and verify DAGs

Use Airflow's Infisical identity at the prompt. The deployment creates a
metadata database, an admin login, and encryption keys on first install.
It sets the image and Spark endpoint used by the task pods.

```bash
scripts/setup/foundation/sync-storage-secret.sh airflow
scripts/setup/pipelines/offline.sh airflow
kubectl get pods,pvc,ingress -n orchestrator-ns
```

Airflow loads the DAGs automatically from `/opt/airflow/dags/current` once
the DAG PVC is populated. If this is an empty PVC, seed it once from the
current committed checkout, or publish using the Jenkins DAG sync job if
you have already installed Jenkins.

```bash
scripts/setup/pipelines/offline.sh dags
kubectl -n orchestrator-ns exec deploy/airflow-scheduler -- airflow dags list
kubectl -n orchestrator-ns logs deploy/airflow-dag-processor --since=5m
```

Sign in at [Airflow](http://airflow.localhost:8080) as `airflow`. Retrieve
the generated password privately from the `airflow-admin-password` key of
`orchestrator-ns/airflow-runtime-secrets`. In the UI, run or backfill a
monthly interval for which TLC data exists. Check ingestion, preprocessing,
and validation task logs. Run the Team A dashboard DAG after the three taxi
DAGs complete for the same month, then verify the resulting data in
`public.team_a_monitoring_dashboard`.

For later DAG changes, publish with the [Jenkins DAG sync job](../../DAG_SYNC.md).
For a new batch image, rerun the offline build with a new `BATCH_TAG` and
update Airflow's `BATCH_PROCESSOR_IMAGE` variable to that tag.
[Airflow k3d chart guide](../../helm/airflow/README-k3d.md)

## 5. Deploy the online pipeline

### Build and push the streaming images

```bash
export HARBOR_REGISTRY=localhost:5000
export FLINK_TAG=1.2
scripts/setup/images/fetch-online-inputs.sh jars
scripts/setup/images/publish.sh online
```

The input script downloads the JARs into the ignored `assets/jars/` tree
from Maven Central and Confluent. The build script uses the repository root
as context and pushes these images to the Harbor project.

| Registry image under `nyc-data-platform` | Dockerfile |
| --- | --- |
| `nyc-taxi-cp-server-connect:7.9.2-jdbc` | `helm/confluent/Dockerfile.kafka-connect-jdbc` |
| `online-flink-k8s:$FLINK_TAG` | `src/online_pipeline/stream_engine/Dockerfile.kubernetes` |

The source Connect worker uses the upstream `debezium/connect:3.0.0.Final`
image. The host source stack builds its Cassandra CDC and generator images
with Docker Compose.

### Deploy Kafka, Schema Registry, Connect, and Debezium

Use the Kafka Connect Infisical identity at the prompt. The JDBC worker
reads its database credentials from `connect-datamart-credentials`.

```bash
scripts/setup/foundation/sync-storage-secret.sh kafka-connect
scripts/setup/pipelines/online.sh messaging
kubectl get pods,kafkatopics -n message-queue-ns
curl -fsS http://debezium-connect.localhost:8080/connectors
curl -fsS http://kafka-connect.localhost:8080/connectors
```

The script installs the pinned CFK and Debezium Operator charts, applies
the broker and Connect resources, and waits for Kafka, Schema Registry, the
JDBC worker, and the topics. PostgreSQL and MongoDB CDC connectors run on
the separate Debezium Connect Deployment. The Cassandra CDC process runs
in Compose and sends Kafka traffic through NGINX on node port 30092.
[Confluent deployment](../../helm/confluent/README.md) · [Debezium deployment](../../helm/debezium/README.md)

### Deploy Flink

```bash
scripts/setup/pipelines/online.sh flink
kubectl -n computing-ns get flinkdeployments,pods
```

The chart installs the Flink operator, three preprocessing jobs, and the
feature aggregation job. Wait for all four jobs to report `RUNNING` before
starting the sources. Check the aggregate job at [Flink](http://flink.localhost:8080).
[Flink Operator chart and savepoints](../../helm/flink-operator/README.md)

### Start source databases, generators, and connector registration

Allow cluster access to the database ports 10001, 9042, and 27017 on
`K8S_SOURCE_DB_HOST` when the Compose containers start. MongoDB advertises this same IP in its replica
set. Fetch the November 2025 replay inputs into the filenames expected by
the generators. The repository's generator for the `fhvhv_taxi` collection
uses the TLC `fhv_tripdata` file with a `pickup_datetime` column.
[NYC TLC trip record downloads](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

```bash
scripts/setup/images/fetch-online-inputs.sh datasets
scripts/setup/pipelines/online.sh sources
docker compose --project-directory . -f local/docker-compose.source.yaml ps -a
```

The two connector registration containers should exit with code 0. Check the
connector and task states for `RUNNING`, then open
[Confluent Control Center](http://control-center.localhost:8080) to verify
records on the raw, clean, and `online-feature` topics. As replay advances
the Flink event-time windows, the datamart count should increase.

```bash
for connector in source-postgres-green-taxi source-mongodb-fhvhv-taxi; do
  curl -fsS "http://debezium-connect.localhost:8080/connectors/$connector/status"
  printf '\n'
done
curl -fsS http://kafka-connect.localhost:8080/connectors/online-feature-sink/status
kubectl -n storage-ns exec datamart-postgres-0 -- sh -ec \
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT count(*) FROM public.online_feature"'
```

Continue with [analytics, feature serving, and operations](SERVICES.md).
