# NYC Taxi Data Platform

The NYC Taxi Data Platform demonstrates how a technology company can help a New York City mobility customer compare monthly trip volumes and revenue, monitor current ride demand, and use trip data for analytics and machine learning.

## Contents

- [Business Problem](#business-problem)
- [Architecture](#architecture)
- [Kubernetes setup](#kubernetes-setup)
- [Offline pipeline](#offline-pipeline)
  - [Airflow DAG flow](#airflow-dag-flow)
  - [Spark cluster](#spark-cluster)
- [Online pipeline](#online-pipeline)
  - [Streaming overview](#streaming-overview)
  - [Data sources and CDC](#data-sources-and-cdc)
  - [Flink jobs](#flink-jobs)
  - [Flink clusters](#flink-clusters)
- [Analytics and feature serving](#analytics-and-feature-serving)
  - [Superset dashboards and SQL Lab](#superset-dashboards-and-sql-lab)
  - [Feast feature store](#feast-feature-store)
  - [Deploy Feast on k3d](#deploy-feast-on-k3d)
- [Jenkins - CI/CD pipeline](#jenkins---cicd-pipeline)
  - [Build, test, and publish images](#build-test-and-publish-images)
  - [Kubernetes deployments](#kubernetes-deployments)
- [Monitoring and logging](#monitoring-and-logging)
  - [Metrics with Prometheus and Grafana](#metrics-with-prometheus-and-grafana)
  - [Centralized logging with the Elastic Stack](#centralized-logging-with-the-elastic-stack)

## Architecture

![NYC Taxi Data Platform architecture showing Kubernetes workloads and Docker Compose dependencies](assets/architecture.png)

[Editable draw.io diagram](assets/architecture.drawio) · [C4 context, container, and component views](assets/architecture/README.md)


## Business Problem

In this scenario, a New York City mobility company works with transportation partners that cover Yellow Taxi, Green Taxi, and High Volume For-Hire Vehicles (FHVHV). Each partner records trips in its own system. The customer needs a consistent way to compare performance across the three services and track changes in demand between monthly reports.

Our role as the technology provider is to standardize the trip data and give the customer's teams three ways to use it.

| Business need | How the platform supports it |
| --- | --- |
| **Operations dashboards** | Operations teams use monthly trip counts and reported revenue to compare performance by service and pickup zone. Near-real-time views show where trip activity is changing during the day. |
| **Self-service SQL** | Product owners and analysts use SQL Lab to investigate changes in dashboard metrics, answer follow-up questions, and explore trip-level data. |
| **Feature APIs** | Data scientists retrieve historical features as of each observation time for analysis and model training. Applications retrieve the latest available features by pickup zone and service for rules such as flagging unusually high demand, or for machine learning use cases such as ride demand forecasting. |

The demo uses public NYC Taxi and Limousine Commission (TLC) trip records for monthly reporting and simulated partner feeds for streaming analytics and feature serving.

![C4 system context diagram showing NYC taxi data providers, the NYC Taxi Data Platform, product owners and data analysts, and data scientists or ML engineers](assets/readme-diagrams/business-system-context.png)

[Editable draw.io diagram](assets/readme-diagrams/business-system-context.drawio)

<!-- The batch pipeline uses public [NYC TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) for Yellow Taxi, Green Taxi, and High Volume For-Hire Vehicles (FHVHV). In the streaming pipeline, generators simulate Green Taxi trips in PostgreSQL, Yellow Taxi trips in Cassandra, and FHVHV trips in MongoDB. -->

## Kubernetes setup
<!-- 
Overview: Main idea of this setup include
Prerequisite: K3d version, kubectl version, how much resource does this k3d current consume.
Step 1: Setup k3d cluster, provide script to setup.
Step 2: Script to setup nginx ingress.
Step 3: Script to setup infisical: Setup secret to let those file get image.
Step 4: Script to setup offline pipeline:
- Build image, push to image registry.
- Host Airflow: Assume it will automatically get the dag already.
- Host Minio, datamart, and Spark.
Step 5: Script to setup online pipeline:
- Host Kafka, debezium, and kafka connect.
- Host Flink.
- Host data source.
Step 6: Host end-user service.
- Host trino
- Usecase 1: Host superset.
- Usecase 2: Host Online feature api + online feature store.
Step 7: Host monotiring service
Step 8: Host logging service.
Step 9: Host CI/CD services.

 -->

<!-- We can't assume, write how to setup a k3d cluster, list its version here -->
Run commands from the repository root. The local deployment assumes an existing k3d cluster named `data-platform-cluster`, a `local-path` StorageClass, and host port `8080` routed to the shared NGINX controller. Use `kubectl` and Helm for Kubernetes releases and Docker Compose for the host dependencies. Keep credentials in local env files or Kubernetes Secrets.

```bash
scripts/start-k3d-cluster.sh
kubectl get nodes
kubectl get storageclass local-path
```

1. **Install monitoring and ingress.** Follow the [monitoring setup](#metrics-with-prometheus-and-grafana) first. NGINX, Trino, Superset, and the Jenkins metrics overlay use the Prometheus Operator's `ServiceMonitor` CRD. Then install the shared ingress controller.

   ```bash
   helm upgrade --install nginx-ingress helm/ingress-nginx -n default \
     -f helm/ingress-nginx/values.yaml --wait --timeout 10m
   kubectl get ingressclass nginx
   kubectl get pods,svc -n nginx-ingress
   ```

2. **Configure Harbor and image pulls.** Set `HARBOR_REGISTRY` to the host's LAN address (currently `192.168.1.7:5000`) and `HARBOR_K3D_REGISTRY` to the k3d Docker network gateway (`172.18.0.1:5000`) in the ignored root `.env`; `.env.example` documents both. For shell commands that use Harbor, load the environment with `set -a; source .env; set +a`. Jenkins derives the registry URL and project path from `HARBOR_REGISTRY`; k3d workloads use `HARBOR_K3D_REGISTRY` to reach the HTTP registry through the configured containerd mirror. For a new host registry, configure the hostname, storage path, and local passwords in the [Harbor configuration](src/harbor/harbor.yml) and use the installer under [src/harbor/installer](src/harbor/installer). The generated Compose wrapper contains host-specific paths. Create the `nyc-data-platform` project and configure the [Harbor proxy and k3s registry mirror](helm/harbor-proxy/README.md). Create `harbor-image-pull` in the namespaces that use private images.

   When Harbor's LAN IP changes, update `HARBOR_REGISTRY` in `.env` and update the Jenkins namespace's `harbor-image-pull` Secret for the new address. Keep `HARBOR_K3D_REGISTRY` set to the gateway in the k3d registry mirror config. Load the environment and refresh the workload pull Secrets from the Jenkins namespace:

   ```bash
   set -a
   source .env
   set +a
   HARBOR_PULL_SECRET_SOURCE_NAMESPACE=jenkins scripts/update-harbor-pull-secrets.sh
   ```

   Jenkins publishing and the Jenkins agent image use `HARBOR_REGISTRY`. The refresh script adds the `HARBOR_K3D_REGISTRY` key while preserving the existing registry entries in the Jenkins pull Secret.

   The Harbor hostname in [src/harbor/harbor.yml](src/harbor/harbor.yml) is `harbor.localhost` so Harbor generates matching UI and API URLs. After changing it, regenerate Harbor's Compose configuration from `src/harbor/installer` with `bash ./prepare`, then start the Compose stack, install the `harbor-proxy` bridge (which forwards to the host Compose port `5000`), and apply the ingress:

   ```bash
   (cd src/harbor/installer && bash ./prepare)
   docker compose --project-directory . -f local/docker-compose.harbor.yaml up -d
   helm upgrade --install harbor-proxy helm/harbor-proxy \
     -n image-registry --create-namespace --set service.nodePort=30501 --wait
   kubectl apply -f helm/harbor/harbor-ingress.yaml
   ```

   The ingress rule uses `harbor.localhost` in namespace `image-registry` and the existing local ingress entry point on host port `8080`; open `http://harbor.localhost:8080`. The Harbor proxy chart's `harbor.host` must resolve to the Docker host gateway from the k3d network (the default is `172.18.0.1`). The proxy uses NodePort `30501` because `30500` is already allocated by the image pull proxy.
3. **Install datamart PostgreSQL.** Create the `data-platform` namespace and the `datamart-postgres-auth` Secret with `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB`. Then install the chart and initialize the streaming sink table. [Datamart deployment guide](helm/postgres/README.md)

   ```bash
   helm upgrade --install datamart helm/postgres -n data-platform \
     -f helm/postgres/values-k3d.yaml --wait --timeout 10m
   kubectl exec -i -n data-platform datamart-postgres-0 -- sh -lc \
     'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
     < helm/postgres/online_feature.sql
   ```

4. **Deploy the pipelines.** Follow the [offline pipeline](#offline-pipeline) and [online pipeline](#online-pipeline) steps. Install Hive Metastore in `data-platform` before Trino; Trino also requires MinIO, Cassandra, and the datamart to be reachable. Then deploy Superset.
5. **Set up operations.** Install [Jenkins](#build-test-and-publish-images) to build, publish, and deploy images. Install the [Elastic logging stack](#centralized-logging-with-the-elastic-stack) for searchable container logs.
6. **Enable feature serving.** Follow the optional [Feast k3d setup](#deploy-feast-on-k3d) once the datamart and Airflow are ready.

```bash
helm list -A
kubectl get ingress -A
```

## Offline pipeline

### Airflow DAG flow

#### How the DAGs fit together

The three monthly source DAGs ingest NYC TLC trip files and publish reusable ride-level datasets in the MinIO lakehouse. A team adds a datamart DAG when it needs to select, standardize, or aggregate those shared datasets for a specific use case. Team A's dashboard DAG is one example. It reads the validated trips and publishes monthly metrics to PostgreSQL for Superset.

[![Airflow source DAGs feed the shared MinIO lakehouse and the Team A PostgreSQL datamart](assets/readme-diagrams/airflow-dag-flow.png)](assets/readme-diagrams/airflow-dag-flow.png)

[Editable draw.io diagram](assets/readme-diagrams/airflow-dag-flow.drawio)

#### Source DAG example · Green Taxi

Each source DAG follows the same sequence. Airflow checks the monthly source file, then a Kubernetes task pod downloads it and uploads the raw Parquet file to MinIO. Preprocessing and validation task pods submit their work through Spark Connect. Both stages write Parquet datasets to the `data-warehouse` bucket.

[![The Green Taxi source DAG checks the TLC file, ingests raw Parquet, and runs Spark preprocessing and validation](assets/readme-diagrams/green-taxi-source-dag.png)](assets/readme-diagrams/green-taxi-source-dag.png)

[Editable draw.io diagram](assets/readme-diagrams/green-taxi-source-dag.drawio)

Each MinIO path shown is under the `nyc_taxi_dataset/` prefix in its bucket. For this example, the preprocessed Spark output is under `preprocessed_parquet_green_taxi/11_2025/` and the validated Spark output is under `validated_green_taxi/11_2025.parquet/`.

#### Datamart use case · Team A dashboard

Team A needs monthly dashboard metrics by taxi type and pickup zone. Its `team_a_dashboard_k8s_dag` runs monthly and uses one sensor per source DAG to wait for successful validation for the same reporting month. The partition task prepares PostgreSQL independently. Once the three sensors and the partition task succeed, Spark reads the validated Parquet, aligns the fields used in the dashboard, and aggregates trip counts, revenue, average fare, distance, and duration.

[![Three same-month validation sensors and PostgreSQL partition preparation gate the Spark aggregation for the Team A dashboard](assets/readme-diagrams/team-a-dashboard-dag.png)](assets/readme-diagrams/team-a-dashboard-dag.png)

[Editable draw.io diagram](assets/readme-diagrams/team-a-dashboard-dag.drawio)

The datamart stores one aggregate row per reporting month, taxi type, and pickup zone. Other teams can build their own datamart DAGs from the same validated trip datasets. [Kubernetes DAGs](src/offline_pipeline/orchestrator/dags/kubernetes)

Trino queries the lake and warehouse through Hive Metastore and exposes the datamart as a separate catalog.

### Spark cluster

The Apache Spark Kubernetes Operator manages a standalone master, one worker, and a long-running Spark Connect server in Kubernetes. Spark Connect hosts the driver, the master allocates executor resources on the worker, and the driver schedules tasks on the executor. The chart and resource manifests are in [helm/spark-kubernetes-operator](helm/spark-kubernetes-operator/README.md).

[![An Airflow task pod submits jobs to Spark Connect, and the standalone master allocates executors on the worker](assets/readme-diagrams/spark-cluster.png)](assets/readme-diagrams/spark-cluster.png)

[Editable draw.io diagram](assets/readme-diagrams/spark-cluster.drawio)

The Spark Master UI lists workers and applications. Open it locally with `kubectl -n spark port-forward service/spark-cluster-master-svc 18081:8080`, then visit [http://localhost:18081](http://localhost:18081). The example below shows one registered worker.

![Spark Master UI showing one active worker and the running and completed application tables](assets/section3/image3.png)

### Deploy the offline pipeline

1. Populate the repository-root `.env` with the MinIO and datamart settings. Install MinIO in Kubernetes using the [MinIO Helm guide](helm/minio/README.md), then deploy the Spark Operator and its Spark cluster and Connect resources.

   ```bash
   kubectl create namespace storage-lakehouse --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n storage-lakehouse create secret generic minio-root-credentials \
     --from-literal=rootUser="$MINIO_ACCESS_KEY" \
     --from-literal=rootPassword="$MINIO_SECRET_KEY" \
     --dry-run=client -o yaml | kubectl apply -f -
   helm upgrade --install minio minio/minio --version 5.4.0 \
     --namespace storage-lakehouse --create-namespace \
     --values helm/minio/values-k3d.yaml --wait --timeout 10m
   kubectl create namespace data-platform --dry-run=client -o yaml | kubectl apply -f -
   ./helm/hive-metastore/create-secrets.sh data-platform
   helm upgrade --install hive-metastore helm/hive-metastore \
     --namespace data-platform --values helm/hive-metastore/values-k3d.yaml \
     --wait --timeout 10m
   kubectl apply -f helm/postgres/datamart-postgres-secret.yaml
   helm upgrade --install datamart helm/postgres \
     --namespace data-platform --values helm/postgres/values-k3d.yaml --wait
   docker build -f src/offline_pipeline/batch_engine/spark/Dockerfile \
     -t localhost:5000/nyc-data-platform/offline-spark:1.9 .
   k3d image import localhost:5000/nyc-data-platform/offline-spark:1.9 \
     --cluster data-platform-cluster
   helm upgrade --install spark-operator helm/spark-kubernetes-operator \
     --namespace spark --create-namespace \
     --values helm/spark-kubernetes-operator/values-k3d.yaml --wait --timeout 5m
   ```

   Follow the [Infisical setup for Spark](helm/infisical/spark/README.md) and wait for
   `minio-credentials` to report `SYNCED=True`. Then apply the Spark workloads.

   ```bash
   kubectl apply -f helm/spark-kubernetes-operator/spark-cluster.yaml
   kubectl apply -f helm/spark-kubernetes-operator/spark-connect.yaml
   kubectl apply -f helm/spark-kubernetes-operator/spark-connect-service.yaml
   kubectl apply -f helm/spark-kubernetes-operator/spark-metrics-network-policy.yaml
   ```

   The MinIO chart creates `data-lake` and `data-warehouse`. Rebuild and import the Spark image if you use a different version from the manifest.

2. Prepare Airflow's registry pull Secret and credentials using the [Airflow k3d guide](helm/airflow/README-k3d.md). The existing `values-k3d.yaml` configures the DAG PVC; apply it to install or update Airflow. Keep real credentials out of tracked files.

   ```bash
   set -a
   source .env
   set +a
   kubectl create namespace airflow --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n airflow create configmap airflow-registry-config \
     --from-literal="HARBOR_REGISTRY=${HARBOR_K3D_REGISTRY}" \
     --dry-run=client -o yaml | kubectl apply -f -
   helm upgrade --install airflow helm/airflow -n airflow \
     -f helm/airflow/values-k3d.yaml --wait --timeout 15m
   kubectl get pods,ingress,pvc -n airflow
   ```

   Use the Jenkins DAG-sync flow in [DAG_SYNC.md](DAG_SYNC.md) to publish Kubernetes DAG changes to the PVC without an Airflow image rollout.

3. In [Airflow](http://airflow.localhost:8080), set the variables listed in the k3d guide, including a versioned `BATCH_PROCESSOR_IMAGE` using `HARBOR_K3D_REGISTRY`, `SPARK_REMOTE=sc://spark-connect.spark.svc.cluster.local:15002`, and the MinIO and datamart settings. Spark and Airflow can reach the datamart through its Kubernetes Service. Trigger a monthly run and verify ingestion, preprocessing, and validation in the task logs. After the dashboard DAG finishes, check `public.team_a_monitoring_dashboard` in the datamart.

## Online pipeline

### Streaming overview

[![Taxi database changes pass through Debezium, Kafka, and Flink to PostgreSQL for live analytics and forecast serving](assets/readme-diagrams/streaming-overview.png)](assets/readme-diagrams/streaming-overview.png)

[Editable draw.io diagram](assets/readme-diagrams/streaming-overview.drawio)

The streaming pipeline turns changes in customer databases into demand, fleet mix, vehicle flow, and speed metrics. Superset queries the PostgreSQL datamart for its live feature charts. For inference, Feast materializes features from PostgreSQL into Redis, and the ride forecast API requests the latest values through the Feast Online API. [Feast feature store](#feast-feature-store)

### Data sources and CDC

The demo simulates three customer companies. Each generator represents a company's application continuously inserting trips into its own database. The data platform captures those changes and publishes them to Kafka for analytics and feature computation. The company systems all run in Docker Compose for the demo. The platform's Cassandra connector also runs in Compose so it can access local CDC files.

[![The three simulated taxi providers publish Cassandra, PostgreSQL, and MongoDB changes to raw Kafka topics through Debezium](assets/readme-diagrams/data-sources-cdc.png)](assets/readme-diagrams/data-sources-cdc.png)

[Editable draw.io diagram](assets/readme-diagrams/data-sources-cdc.drawio)

- **PostgreSQL** enables `wal_level=logical`. Debezium uses `pgoutput`, the `debezium_green_taxi` replication slot, and a filtered publication for `public.green_taxi`.
- **MongoDB** runs a single-member replica set named `rs0`. It advertises `K8S_SOURCE_DB_HOST` so the source connector can open a change stream for `datasource3.fhvhv_taxi` from Kubernetes. A one-shot Compose service registers both source connectors through the Connect REST API. [Debezium deployment guide](helm/debezium/README.md)
- **Cassandra** enables `cdc_enabled: true` on the node and `cdc=true` on the Yellow Taxi table. The dashed arrow shows the file access the standalone connector needs for ongoing capture. The checked-in Compose file shares Cassandra's network namespace with the connector and mounts `cassandra_data` only on the database service, so the connector needs a shared mount to read the CDC files. [Source Compose configuration](local/docker-compose.source.yaml)

### Flink jobs

Three PyFlink applications parse, validate, and normalize CDC records. Each writes to its own clean Kafka topic. The fourth consumes all three clean topics and computes demand, counts by taxi type, inflow and outflow, and trip-speed statistics over 60-second event-time windows that advance every 50 seconds.

[![Three Flink preprocessing jobs publish clean Kafka topics for the windowed feature job and PostgreSQL sink](assets/readme-diagrams/flink-jobs.png)](assets/readme-diagrams/flink-jobs.png)

[Editable draw.io diagram](assets/readme-diagrams/flink-jobs.drawio)

### Flink clusters

The Flink Kubernetes Operator manages four application clusters in the `flink` namespace, one per `FlinkDeployment`. Each cluster has its own JobManager, TaskManager pods, and REST service. The diagram shows what the operator deploys for each application. [Flink Helm settings](helm/flink-operator/values.yaml)

[![The Flink Operator reconciles each FlinkDeployment into an application cluster with a REST service, JobManager, and TaskManager pods](assets/readme-diagrams/flink-clusters.png)](assets/readme-diagrams/flink-clusters.png)

[Editable draw.io diagram](assets/readme-diagrams/flink-clusters.drawio)

The [Flink Web UI](http://flink.localhost:8080) routes to the `online-taxi-features` application. This screenshot from an earlier run shows how the Flink UI displays a streaming job's operator graph.

![Flink job overview showing a running streaming job and its operator graph](assets/section4/image6.png)

### Deploy the online pipeline

1. Install the CFK operator, then apply the Confluent resources and topics using the [Confluent deployment guide](helm/confluent/README.md). Prepare the custom Kafka Connect image with the JDBC plugin and its pull Secret before applying the Connect resource.
2. Deploy the source Connect worker, ingress, and raw topics using the [Debezium deployment guide](helm/debezium/README.md). Fill in `.env` using [.env.example](.env.example), including `K8S_SOURCE_DB_HOST` so the Kubernetes worker can reach the host databases and the MongoDB replica-set address. Once both Connect workers are ready and the datamart table exists, start the generators and the connector registration services.

   ```bash
   docker compose --project-directory . -f local/docker-compose.source.yaml up -d --build
   kubectl get pods -n debezium-ns
   kubectl get kafkatopics -n confluent
   curl -fsS http://debezium-connect.localhost:8080/connectors
   curl -fsS http://kafka-connect.localhost:8080/connectors/online-feature-sink/status
   ```

3. Build and publish the Flink Kubernetes runtime image and configure the pull Secret as described in the [Flink Operator guide](helm/flink-operator/README.md). Install the chart and verify the four applications.

   ```bash
   helm upgrade --install taxi-streaming helm/flink-operator -n flink \
     --create-namespace --wait --timeout 10m
   kubectl get flinkdeployments,pods -n flink
   ```

Check the aggregate job in the Flink UI, verify topic activity in [Confluent Control Center](http://control-center.localhost:8080), and check that the datamart receives rows once the generators produce enough events to advance the windows.

## Analytics and feature serving

### Superset dashboards and SQL Lab

Product owners use the **NYC Taxi Monthly Operations** dashboard to track trips, revenue, fares, and pickup-zone activity by month and taxi type. Data analysts use **SQL Lab** to write queries against **NYC Taxi Datamart** or select **Trino Query Engine** to explore the `datamart`, `dwh`, `silver`, and `cassandra` catalogs.

[![Superset dashboard and SQL Lab connections to PostgreSQL and Trino, with the catalogs exposed through Trino](assets/readme-diagrams/superset-sql-lab.png)](assets/readme-diagrams/superset-sql-lab.png)

[Editable draw.io diagram](assets/readme-diagrams/superset-sql-lab.drawio)

Airflow's monthly dashboard DAG writes the aggregates used by the dashboard. Superset connects directly to the datamart for those charts and keeps its own users, dashboards, and connection settings in a separate metadata PostgreSQL database.

Prepare Hive Metastore, Trino catalogs, Superset image, and required Secrets, then deploy in this order. [Hive Metastore k3d guide](helm/hive-metastore/README.md) · [Trino k3d guide](helm/trino/README.md) · [Superset k3d guide](helm/superset/README.md)

```bash
./helm/hive-metastore/create-secrets.sh data-platform
helm upgrade --install hive-metastore helm/hive-metastore \
  -n data-platform -f helm/hive-metastore/values-k3d.yaml \
  --wait --timeout 10m
helm upgrade --install trino helm/trino -n trino --create-namespace \
  -f helm/trino/values-k3d.yaml --wait --timeout 15m
helm upgrade --install superset helm/superset -n superset --create-namespace \
  -f helm/superset/values-k3d.yaml --no-hooks --wait --timeout 15m
kubectl exec -n trino deploy/trino-coordinator -- trino --execute 'SHOW CATALOGS'
kubectl get pods,ingress -n superset
```

Open [Superset](http://superset.localhost:8080) for the dashboard and SQL Lab, or use the [Trino UI](http://trino.localhost:8080) to inspect queries.

### Feast feature store

Feast serves the same feature definitions for training and inference. The offline source is `datamart.public.online_feature` queried through Trino; its PostgreSQL-backed `datamart` catalog exposes the table filled by the Kafka Connect sink with Flink's windowed demand, fleet, flow, and trip-speed aggregates. Feast uses `window_end` as the feature event timestamp and keys features by pickup zone (`pulocationid`) and `taxi_type`.

```mermaid
flowchart TD
    Flink["Flink windowed features"] -->|"Kafka online-feature topic and JDBC sink"| History["PostgreSQL datamart · public.online_feature"]
    Trino["Trino · datamart catalog"] --> History
    Scheduler["Airflow · feast_materialization_dag"] -->|"Every minute in the Compose setup"| Materialize["Feast · materialize-incremental"]
    History -->|"Read new feature rows"| Materialize
    Materialize -->|"Update latest features by zone and taxi type"| Redis["Redis online store"]

    Scientist["Data scientist · training notebook"] -->|"Entities and observation timestamps"| Offline["Feast Offline API · Arrow Flight"]
    Offline -->|"Point-in-time query"| Trino
    Offline -->|"Historical feature dataset"| Scientist

    Serving["Ride forecast API · model inference"] -->|"Pickup zone and taxi type"| Online["Feast Online API · HTTP"]
    Online -->|"Look up latest materialized features"| Redis
    Online -->|"Feature values for inference"| Serving
```
[![Feast reads historical features from PostgreSQL for training and materializes the latest features to Redis for inference](assets/readme-diagrams/feast-feature-store.png)](assets/readme-diagrams/feast-feature-store.png)

[Editable draw.io diagram](assets/readme-diagrams/feast-feature-store.drawio)

- **Training** uses `get_historical_features` via the Offline API on port `8815`. Feast retrieves features available at each observation timestamp so the training notebook can build a point-in-time dataset. [Taxi demand training notebook](src/development/notebooks/taxi_demand_training.ipynb)
- **Inference** uses `get_online_features` via the Online API on port `6566`. The forecast service retrieves the latest materialized features for a pickup zone and taxi type from Redis. [Ride forecast API](src/development/ride_forcaster_app/README.md)
- **Materialization** runs `feast materialize-incremental` hourly in `feast_materialization_dag`. On k3d, Airflow launches a `KubernetesPodOperator` task with the Feast image from Harbor. In Compose, it uses `DockerOperator`. Scheduled runs use the data interval end as the cutoff. The first incremental run can look back up to the feature view's 365-day TTL. Later runs resume from the last materialized position recorded in the Feast registry. [Compose feature store setup](src/development/feature_store/README.md)

### Deploy Feast on k3d

Start with the datamart PostgreSQL service and the initialized `public.online_feature` table. Install persistent Redis in `feature-store` and create the Airflow namespace if needed. The sync script reads `datamart-postgres-auth` and creates `feast-runtime-credentials` in both namespaces.

```bash
helm upgrade --install feast-redis helm/redis -n feature-store \
  --create-namespace --wait --timeout 5m
kubectl create namespace airflow --dry-run=client -o yaml | kubectl apply -f -
python3 helm/feast-api/scripts/sync-runtime-secret.py
```

Create `harbor-image-pull` in both namespaces. Deploy the APIs through the [Jenkins Feast job](#kubernetes-deployments) or install them manually with the k3d profile. For a manual install, confirm the configured image exists in Harbor and override `image.repository` and `image.tag` if needed. The profile runs `feast apply` before installing or upgrading the APIs to register the feature definitions in PostgreSQL. [Redis chart](helm/redis/README.md) · [Feast API chart](helm/feast-api/README.md)

```bash
helm upgrade --install feast-api helm/feast-api -n feature-store \
  -f helm/feast-api/values-k3d.yaml --wait --timeout 10m
kubectl get pods,svc,ingress -n feature-store
```

Enable `feast_materialization_dag` in Airflow and verify a successful run after Flink has written feature rows to the datamart. The APIs and new materialization pods pull the shared Harbor `:dev` tag. If you configure a custom image for the APIs, use the same image in the Kubernetes materialization DAG and publish the DAG update through [DAG_SYNC.md](DAG_SYNC.md). To load historical rows older than the feature view TTL, follow the chart guide's one-time materialization instructions. [Kubernetes materialization DAG](src/offline_pipeline/orchestrator/dags/kubernetes/feast_materialization_pod_dag.py) · [Feast API chart](helm/feast-api/README.md)

## Jenkins - CI/CD pipeline

### Build, test, and publish images

The Jenkins controller runs on Kubernetes at [jenkins.localhost:8080](http://jenkins.localhost:8080). The Kubernetes plugin launches temporary `build-agent-group` pods with Python, uv, and a Docker-in-Docker sidecar. The `nyc-data-platform` folder supports single-branch jobs that default to `dev` and optional multibranch jobs that discover `main` and `dev` when the module's `Jenkinsfile` exists. Each job runs the checks in that file and publishes images to Harbor. Tags use the job's build number, such as `1.42` for a single-branch job or `1.42-dev` for a multibranch `dev` build.

The `offline-airflow-dag-sync` job checks out the Kubernetes DAGs, validates Python syntax, and publishes a versioned DAG folder to the Airflow PVC. Its build agent runs in the `airflow` namespace with that PVC mounted; the Jenkins controller has a narrowly scoped RoleBinding to create that agent. See [DAG sync](DAG_SYNC.md). The job targets `dev` and should be run after the Jenkinsfile is present on the remote branch.

1. Build the agent image using `src/jenkins/k8s-agent/Dockerfile` with `src/jenkins/k8s-agent` as its build context, and publish it to Harbor. Create the `jenkins` namespace and pull Secret, then create the application namespaces listed in `helm/jenkins/deployer-rbac.yaml` before applying that manifest. [Jenkins k3d guide](helm/jenkins/K3D.md)
2. Install the controller with its metrics overlay after the Prometheus Operator CRDs are available.

   ```bash
   set -a
   source .env
   set +a
   helm upgrade --install jenkins helm/jenkins -n jenkins --create-namespace \
     -f helm/jenkins/values-k3d.yaml \
     --set-string "agent.image.registry=${HARBOR_REGISTRY}" \
     --set-string "agent.additionalContainers[0].args=--tls=false --insecure-registry=${HARBOR_REGISTRY}" \
     -f src/observability/jenkins/values-prometheus.yaml \
     --wait --timeout 10m
   kubectl get pods,ingress,servicemonitors -n jenkins
   ```

3. Store the GitHub and Harbor credentials in Jenkins. Set `HARBOR_REGISTRY` in the ignored root `.env` (currently `192.168.1.7:5000`). For a fresh controller, set the Jenkins API variables from the [pipeline configuration guide](src/jenkins/SETUP.md#jenkins-credentials) and run the job creation script; it reads that registry value and derives the push URL and project path.

   ```bash
   export JENKINS_URL=http://jenkins.localhost:8080
   set -a
   source .env
   set +a
   bash src/jenkins/create-pipelines.sh
   ```

   The custom Jenkins agent image also uses `HARBOR_REGISTRY` for its Harbor
   tag and Kubernetes pull reference. When the host registry address changes,
   update the Jenkins namespace's `harbor-image-pull` Secret with the new
   `HARBOR_REGISTRY` address, then run the pull-secret refresh script above.
   Keep the Harbor username and password in your local environment.

Configure multibranch jobs using the setup guide. For webhook-triggered single-branch builds, point GitHub at a reachable Jenkins URL ending in `/github-webhook/`. Verify a build in Jenkins and the published tag in Harbor. [Pipeline job setup](src/jenkins/SETUP.md#create-the-folder-properties-and-pipeline-jobs)

### Kubernetes deployments

- **Feast API.** The feature-store multibranch `dev` job owns deployment. It publishes the versioned build and the shared `:dev` tag, then runs a Helm upgrade with that shared tag and a build-specific rollout ID. The single-branch job publishes versioned builds. Set up Redis, the runtime and image-pull Secrets, and Jenkins deployer permissions before the first deployment. [Feast k3d setup](#deploy-feast-on-k3d) · [Jenkins deployment permissions](helm/jenkins/K3D.md#jenkins-deployment-permissions)
- **Flink.** The streaming job builds the Compose job-init image and the Kubernetes runtime image in separate stages. Its deployment stage is gated to `main`. The current `main` branch has no module Jenkinsfile, so deploy the Kubernetes image published by the `dev` build manually. Set `flink.image` to its full Harbor image reference when installing or upgrading the chart. [Streaming Jenkinsfile](src/online_pipeline/stream_engine/Jenkinsfile) · [Flink Operator guide](helm/flink-operator/README.md)

For Airflow batch tasks, set `BATCH_PROCESSOR_IMAGE` to the new versioned Harbor tag. The next task pods use it without an Airflow release upgrade.

## Monitoring and logging

### Metrics with Prometheus and Grafana

[![Prometheus scrapes Kubernetes and application metrics for Grafana, with optional targets for Feast and Spark](assets/readme-diagrams/prometheus-grafana-metrics.png)](assets/readme-diagrams/prometheus-grafana-metrics.png)

[Editable draw.io diagram](assets/readme-diagrams/prometheus-grafana-metrics.drawio)

The `kube-prometheus-stack` chart runs the Prometheus Operator, Prometheus, and Grafana in `monitoring`. The stack collects Kubernetes and node metrics. Prometheus discovers application endpoints through `ServiceMonitor` objects labeled `release: prometheus-stack`. The Jenkins overlay enables its metrics plugin. Feast metrics require deployment of the Feast API and its optional online ServiceMonitor with the same label. `src/observability/metrics` deploys a PostgreSQL exporter using the existing `datamart-postgres-auth` Secret, ServiceMonitors for datamart, Kafka, and Kafka Connect, and a small REST API exporter for the active Debezium worker in `debezium-ns`. CFK exposes Kafka and Kafka Connect JMX metrics on port 7778. The Debezium exporter reports connector and task states from the worker's Connect REST API.

| Grafana dashboard | What it shows |
| --- | --- |
| Kubernetes dashboards | Node and workload resource usage using the stack's built-in dashboards |
| **NGINX Ingress Overview** | Request rate, 5xx responses, p95 latency, and active connections |
| **Jenkins Overview** | Build queue, results, duration, and executor activity |
| **Spark Cluster Overview** | Registered workers, running applications, JVM memory, and Spark Connect activity when the Spark overlay is enabled |
| **Apache Superset Overview** | StatsD exporter health, received packets, and Superset metrics when its StatsD integration is enabled |
| **Trino Overview** | Coordinator scrape health, query activity and rates, cluster memory reservation, and JVM heap |
| **Datamart PostgreSQL Overview** | PostgreSQL availability, active connections, transaction rates, cache hit ratio, and row activity |
| **Kafka Broker Overview** | Broker scrape status, active connections by listener, JVM heap, process CPU, and memory |
| **Debezium Connect Overview** | Worker REST health, connector and task states, failed connectors, and task counts |

Trino, Superset, and optional Feast metrics can also be queried in Grafana Explore.

Create the `monitoring` namespace and the `grafana-admin` Secret with the keys `admin-user` and `admin-password` before installation. Grafana persistence uses the cluster's `local-path` StorageClass; check that it exists with `kubectl get storageclass local-path`. The override provisions a 5 GiB PVC and the chart mounts it at `/var/lib/grafana`, where Grafana keeps its database. Verify it after installation with `kubectl get pvc,pods -n monitoring`.

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm upgrade --install prometheus-stack prometheus-community/kube-prometheus-stack \
  --version 93.9.0 -n monitoring \
  -f helm/kube-prometheus-stack/values.yaml \
  -f helm/kube-prometheus-stack/values-spark.yaml \
  -f helm/kube-prometheus-stack/values-grafana-persistence.yaml --wait --timeout 15m
kubectl apply -k src/observability/grafana
kubectl apply -k src/observability/grafana/jenkins
kubectl apply -k src/observability/metrics
kubectl get pods,ingress -n monitoring
kubectl get servicemonitors -A -l release=prometheus-stack
kubectl get pods,svc -n data-platform -l app.kubernetes.io/name=datamart-postgres-exporter
```

The Spark overlay discovers the master, worker, and Connect driver pods in the `spark` namespace by their Spark Operator role labels. The Spark image includes the built-in Prometheus servlet configuration; the Connect driver mounts the same metrics file from a ConfigMap because the operator mounts its own Spark configuration over the image's `conf` directory. Superset does not expose a Prometheus endpoint directly; its `StatsdStatsLogger` sends metrics to `superset-statsd-exporter`, which Prometheus scrapes through a ServiceMonitor. Trino's chart enables a JMX exporter sidecar and coordinator ServiceMonitor, and the Grafana dashboard is provisioned with the rest of the observability dashboards.

Open [Grafana](http://grafana.localhost:8080) and run the Prometheus query `up` in Explore to check each expected target. A value of `1` means Prometheus can scrape it. For missing Kubernetes targets, check the ServiceMonitor label, selected Service, and named metrics port.

### Centralized logging with the Elastic Stack

```mermaid
flowchart LR
    Logs[Kubernetes container logs] --> Filebeat
    Filebeat --> Elasticsearch[Elasticsearch ingest pipeline]
    Elasticsearch --> Kibana
```

Elastic Cloud on Kubernetes (ECK) manages Filebeat, Elasticsearch, and Kibana. Filebeat reads Kubernetes container logs across namespaces and sends them directly to Elasticsearch. The ingest pipeline adds missing Kubernetes metadata and extracts log levels before indexing events as `kubernetes-logs-YYYY.MM.dd`. In Kibana, the **Application Services Logs** dashboard shows log volume, counts by namespace, recent messages, and errors. [Logging stack guide and dashboard](helm/eck-stack/README.md#application-services-logs-dashboard)

```bash
bash helm/eck-stack/install.sh
kubectl get elasticsearch,kibana,beats -n logging
kubectl get pods,ingress -n logging
```

Open [Kibana](http://kibana.localhost:8080) and use the `elastic` account from the [logging stack guide](helm/eck-stack/README.md#kibana-login-credentials). In Discover, select or create a `kubernetes-logs-*` data view with `@timestamp` as the time field. Filter by `kubernetes.namespace: "flink"` or `kubernetes.namespace: "airflow"` to check application logs. For a live pod, use `kubectl logs -n <namespace> <pod> -c <container>`. Use Airflow task logs or Kibana after a task pod is removed, and `docker compose logs` with the matching Compose file for host services.
