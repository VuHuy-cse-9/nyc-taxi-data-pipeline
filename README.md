# NYC Taxi Data Platform

This platform processes New York City taxi trip records for analytics and machine learning. Airflow schedules historical processing in Spark, while Debezium, Kafka, and Flink process changes from simulated taxi providers. Trino and Superset provide SQL access and dashboards. Feast defines features for training and inference.

## Contents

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
- [Jenkins - CI/CD pipeline](#jenkins---cicd-pipeline)
  - [Build, test, and publish images](#build-test-and-publish-images)
  - [Planned Kubernetes deployments](#planned-kubernetes-deployments)
- [Monitoring and logging](#monitoring-and-logging)
  - [Metrics with Prometheus and Grafana](#metrics-with-prometheus-and-grafana)
  - [Centralized logging with the Elastic Stack](#centralized-logging-with-the-elastic-stack)

## Architecture

[![NYC Taxi Data Platform architecture showing Kubernetes workloads and Docker Compose dependencies](assets/architecture.png)](assets/architecture.png)

[Editable draw.io diagram](assets/architecture.drawio) · [C4 context, container, and component views](assets/architecture/README.md)

| Runtime | Services |
| --- | --- |
| Kubernetes (k3d) | NGINX Ingress, Airflow, Confluent Platform, Debezium Connect, Flink, datamart PostgreSQL, Trino, Superset, Jenkins, Prometheus, Grafana, and the Elastic logging stack |
| Docker Compose | MinIO, Hive Metastore, Spark and Spark Connect, Harbor, simulated provider databases and data generators, and the standalone Cassandra CDC process |
| Optional serving | The Feast online and offline APIs have a Helm chart. The repository also provides a Compose setup for Feast backing services and the ride forecast API. |

The batch pipeline uses public [NYC TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) for Yellow Taxi, Green Taxi, and High Volume For-Hire Vehicles (FHVHV). In the streaming pipeline, generators simulate Green Taxi trips in PostgreSQL, Yellow Taxi trips in Cassandra, and FHVHV trips in MongoDB.

## Kubernetes setup

Run commands from the repository root. The local deployment assumes an existing k3d cluster named `data-platform-cluster`, a `local-path` StorageClass, and host port `8080` routed to the shared NGINX controller. Use `kubectl` and Helm for Kubernetes releases and Docker Compose for the host dependencies. Keep credentials in local env files or Kubernetes Secrets.

```bash
kubectl config use-context k3d-data-platform-cluster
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

2. **Configure Harbor and image pulls.** For a new host registry, configure the hostname, storage path, and local passwords in the [Harbor configuration](src/harbor/harbor.yml) and use the installer under [src/harbor/installer](src/harbor/installer). The generated Compose wrapper contains host-specific paths. Create the `nyc-data-platform` project and configure the [Harbor proxy and k3s registry mirror](helm/harbor-proxy/README.md). Create `harbor-image-pull` in the namespaces that use private images. Match the registry address across the mirror, Secrets, Jenkins settings, and image references. The checked-in values use `192.168.2.21:5000`.
3. **Install datamart PostgreSQL.** Create the `data-platform` namespace and the `datamart-postgres-auth` Secret with `POSTGRES_USER`, `POSTGRES_PASSWORD`, and `POSTGRES_DB`. Then install the chart and initialize the streaming sink table. [Datamart deployment guide](helm/postgres/README.md)

   ```bash
   helm upgrade --install datamart helm/postgres -n data-platform \
     -f helm/postgres/values-k3d.yaml --wait --timeout 10m
   kubectl exec -i -n data-platform datamart-postgres-0 -- sh -lc \
     'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
     < helm/postgres/online_feature.sql
   ```

4. **Deploy the pipelines.** Follow the [offline pipeline](#offline-pipeline) and [online pipeline](#online-pipeline) steps. Install Trino after MinIO, Hive Metastore, Cassandra, and the datamart are reachable, then deploy Superset.
5. **Set up operations.** Install [Jenkins](#build-test-and-publish-images) for CI and the [Elastic logging stack](#centralized-logging-with-the-elastic-stack) for searchable container logs.

```bash
helm list -A
kubectl get ingress -A
```

## Offline pipeline

### Airflow DAG flow

#### How the DAGs fit together

The three monthly source DAGs ingest NYC TLC trip files and publish reusable ride-level datasets in the MinIO lakehouse. A team adds a datamart DAG when it needs to select, standardize, or aggregate those shared datasets for a specific use case. Team A's dashboard DAG is one example. It reads the validated trips and publishes monthly metrics to PostgreSQL for Superset.

```mermaid
flowchart TD
    TLC["NYC TLC · Monthly trip Parquet files"]
    subgraph SourceDAGs["Reusable monthly lakehouse DAGs"]
        Green["green_taxi_k8s_dag"]
        Yellow["yellow_taxi_k8s_dag"]
        FHVHV["fhvhv_taxi_k8s_dag"]
    end
    TLC --> Green
    TLC --> Yellow
    TLC --> FHVHV
    Green --> Lakehouse
    Yellow --> Lakehouse
    FHVHV --> Lakehouse
    Lakehouse["MinIO lakehouse · raw, preprocessed, and validated trips"]
    Lakehouse -->|"Read validated trips"| TeamDAG["Team-specific datamart DAG · Team A dashboard"]
    TeamDAG -->|"Write dashboard metrics"| Datamart["PostgreSQL datamart"]
```

#### Source DAG example · Green Taxi

Each source DAG follows the same sequence. Airflow checks the monthly source file, then a Kubernetes task pod downloads it and uploads the raw Parquet file to MinIO. Preprocessing and validation task pods submit their work through Spark Connect. Both stages write Parquet datasets to the `data-warehouse` bucket.

```mermaid
flowchart TD
    TLC["NYC TLC · green_tripdata_2025-11.parquet"] --> Check["Airflow · Check file availability"]
    Check --> Ingest["Task pod · Download and upload"]
    Ingest -->|"Write raw Parquet file"| Raw["MinIO data-lake · green_taxi/"]
    Raw -->|"Read raw trips"| Preprocess["Spark · Normalize fields"]
    Preprocess -->|"Write preprocessed Parquet dataset"| Prepared["MinIO data-warehouse · preprocessed_parquet_green_taxi/"]
    Prepared -->|"Read preprocessed trips"| Validate["Spark · Apply quality rules and deduplicate"]
    Validate -->|"Write validated Parquet dataset"| Validated["MinIO data-warehouse · validated_green_taxi/"]
```

Each MinIO path shown is under the `nyc_taxi_dataset/` prefix in its bucket. For this example, the preprocessed Spark output is under `preprocessed_parquet_green_taxi/11_2025/` and the validated Spark output is under `validated_green_taxi/11_2025.parquet/`.

#### Datamart use case · Team A dashboard

Team A needs monthly dashboard metrics by taxi type and pickup zone. Its `team_a_dashboard_k8s_dag` runs monthly and uses one sensor per source DAG to wait for successful validation for the same reporting month. The partition task prepares PostgreSQL independently. Once the three sensors and the partition task succeed, Spark reads the validated Parquet, aligns the fields used in the dashboard, and aggregates trip counts, revenue, average fare, distance, and duration.

```mermaid
flowchart TD
    Green["Green Taxi validation"] --> Sensors
    Yellow["Yellow Taxi validation"] --> Sensors
    FHVHV["FHVHV validation"] --> Sensors

    subgraph DashboardDAG["team_a_dashboard_k8s_dag"]
        Sensors["Three sensors · Wait for same-month validation"] --> Aggregate
        Partition["Create the reporting-month partition in PostgreSQL"] --> Aggregate
        Aggregate["Spark · Select and align trip fields, then compute dashboard metrics"]
    end

    MinIO["MinIO data-warehouse · Validated Parquet for all three sources"] -->|"Read reporting month"| Aggregate
    Aggregate -->|"Replace reporting-month rows, inserting via JDBC"| Table["PostgreSQL · public.team_a_monitoring_dashboard"]
    Table --> Dashboard["Superset · NYC Taxi Monthly Operations"]
```

The datamart stores one aggregate row per reporting month, taxi type, and pickup zone. Other teams can build their own datamart DAGs from the same validated trip datasets. [Kubernetes DAGs](src/offline_pipeline/orchestrator/dags/kubernetes)

Trino queries the lake and warehouse through Hive Metastore and exposes the datamart as a separate catalog.

### Spark cluster

The Compose stack runs a Spark Connect server, a standalone master, and one worker. Spark Connect hosts the driver. The master allocates executor resources on the worker, and the driver schedules tasks on the executors.

```mermaid
flowchart TD
    Airflow["Kubernetes · Airflow task pod with PySpark client"]
    subgraph Spark["Docker Compose · Spark standalone cluster"]
        Connect["spark-connect · Spark Connect server and driver"]
        Master["spark-master · Cluster manager"]
        Worker["spark-worker · Runs executors"]
        Connect -->|"Requests resources on port 7077"| Master
        Master -->|"Allocates executors"| Worker
        Connect -->|"Schedules tasks"| Worker
    end
    Airflow -->|"Spark Connect gRPC on host port 15002"| Connect
```

The [Spark Master UI](http://localhost:18081) lists workers and applications. The example below shows one registered worker.

![Spark Master UI showing one active worker and the running and completed application tables](assets/section3/image3.png)

### Deploy the offline pipeline

1. Populate the repository-root `.env` with the MinIO and datamart settings. Create the shared Docker network if needed. Start the Compose services that back the Kubernetes workloads.

   ```bash
   docker network inspect doan_nyc_network >/dev/null 2>&1 \
     || docker network create doan_nyc_network
   docker compose -f docker-compose.offline.yaml up -d minio
   docker compose -f docker-compose.development.yaml up -d hive-metastore
   docker compose -f docker-compose.spark.yaml up -d
   ```

   Create the `data-lake` and `data-warehouse` buckets in the MinIO console at [localhost:9001](http://localhost:9001). Set `SPARK_IMAGE` in `.env` if you use a different Harbor image tag from the Compose default.

2. Prepare Airflow's local values and registry pull Secret using the [Airflow k3d guide](helm/airflow/README-k3d.md). Populate the DAG ConfigMap and install Airflow.

   ```bash
   kubectl create namespace airflow --dry-run=client -o yaml | kubectl apply -f -
   kubectl -n airflow create configmap airflow-kubernetes-dags \
     --from-file=src/offline_pipeline/orchestrator/dags/kubernetes \
     --dry-run=client -o yaml | kubectl apply -f -
   helm upgrade --install airflow helm/airflow -n airflow \
     -f helm/airflow/values-local.yaml --wait --timeout 15m
   kubectl get pods,ingress -n airflow
   ```

3. In [Airflow](http://airflow.localhost:8080), set the variables listed in the k3d guide, including a versioned `BATCH_PROCESSOR_IMAGE`, `SPARK_REMOTE=sc://<docker-host>:15002`, and the MinIO and datamart settings. The dashboard write runs through Spark Connect, so the PostgreSQL endpoint passed to that job must also be reachable from Spark on the Docker network. Trigger a monthly run and verify ingestion, preprocessing, and validation in the task logs. After the dashboard DAG finishes, check `public.team_a_monitoring_dashboard` in the datamart.

## Online pipeline

### Streaming overview

```mermaid
flowchart TD
    Sources["Taxi company databases · Green, Yellow, and FHVHV"]
    Sources -->|"Capture trip changes with Debezium"| Raw["Kafka · Raw change events"]
    Raw --> Flink["Flink · Normalize trips and compute windowed features"]
    Flink --> Features["Kafka · online-feature"]
    Features -->|"Kafka Connect JDBC sink"| Datamart["PostgreSQL · public.online_feature"]

    Datamart -->|"Query latest feature windows"| Superset["Superset · Live feature charts"]
    Superset --> Analytics["Product owners and data analysts"]
    Datamart -->|"Feast materialization"| OnlineStore["Redis · Online feature store"]
    OnlineStore --> Feast["Feast Online API"]
    Feast --> Forecast["Ride forecast API"]
    Forecast --> Clients["Applications requesting demand forecasts"]
```

The streaming pipeline turns changes in customer databases into demand, fleet mix, vehicle flow, and speed metrics. Superset queries the PostgreSQL datamart for its live feature charts. For inference, Feast materializes features from PostgreSQL into Redis, and the ride forecast API requests the latest values through the Feast Online API. [Feast feature store](#feast-feature-store)

### Data sources and CDC

The demo simulates three customer companies. Each generator represents a company's application continuously inserting trips into its own database. The data platform captures those changes and publishes them to Kafka for analytics and feature computation. The company systems all run in Docker Compose for the demo. The platform's Cassandra connector also runs in Compose so it can access local CDC files.

```mermaid
flowchart TD
    subgraph Customers["Simulated customer companies · Docker Compose"]
        subgraph YellowCompany["Yellow Taxi company"]
            YellowGen["Trip generator"] -->|"Insert trips"| Cassandra["Cassandra · CDC-enabled table"]
        end
        subgraph GreenCompany["Green Taxi company"]
            GreenGen["Trip generator"] -->|"Insert trips"| Postgres["PostgreSQL · Logical WAL"]
        end
        subgraph FHVHVCompany["High-volume for-hire vehicle company"]
            FhvhvGen["Trip generator"] -->|"Insert trips"| Mongo["MongoDB · rs0 replica set"]
        end
    end

    subgraph Platform["NYC Taxi Data Platform"]
        CassandraCDC["Standalone Debezium Cassandra CDC · Compose"]
        subgraph K8s["Kubernetes"]
            subgraph Connect["Shared Debezium Connect worker"]
                PGConnector["PostgreSQL connector · pgoutput"]
                MongoConnector["MongoDB connector"]
            end
            Nginx["NGINX · Kafka TCP proxy on port 30092"]
            subgraph Kafka["Kafka · Raw topics"]
                YellowTopic["raw.default.yellow_taxi"]
                GreenTopic["raw.public.green_taxi"]
                MongoTopic["raw.datasource3.fhvhv_taxi"]
            end
            Nginx --> YellowTopic
            PGConnector --> GreenTopic
            MongoConnector --> MongoTopic
        end
        CassandraCDC -->|"Kafka producer"| Nginx
    end

    Cassandra -.->|"CDC commit log files"| CassandraCDC
    Postgres -->|"Logical WAL · host port 10001"| PGConnector
    Mongo -->|"Replica-set change stream · host port 27017"| MongoConnector
```

- **PostgreSQL** enables `wal_level=logical`. Debezium uses `pgoutput`, the `debezium_green_taxi` replication slot, and a filtered publication for `public.green_taxi`.
- **MongoDB** runs a single-member replica set named `rs0`. It advertises `K8S_SOURCE_DB_HOST` so the source connector can open a change stream for `datasource3.fhvhv_taxi` from Kubernetes. A one-shot Compose service registers both source connectors through the Connect REST API. [Debezium deployment guide](helm/debezium/README.md)
- **Cassandra** enables `cdc_enabled: true` on the node and `cdc=true` on the Yellow Taxi table. The dashed arrow shows the file access the standalone connector needs for ongoing capture. The checked-in Compose file shares Cassandra's network namespace with the connector and mounts `cassandra_data` only on the database service, so the connector needs a shared mount to read the CDC files. [Source Compose configuration](docker-compose.source.yaml)

### Flink jobs

Three PyFlink applications parse, validate, and normalize CDC records. Each writes to its own clean Kafka topic. The fourth consumes all three clean topics and computes demand, counts by taxi type, inflow and outflow, and trip-speed statistics over 60-second event-time windows that advance every 50 seconds.

```mermaid
flowchart TD
    RawGreen["Kafka · raw.public.green_taxi"] --> Green["Flink · preprocess-green"]
    RawYellow["Kafka · raw.default.yellow_taxi"] --> Yellow["Flink · preprocess-yellow"]
    RawFhvhv["Kafka · raw.datasource3.fhvhv_taxi"] --> Fhvhv["Flink · preprocess-fhvhv"]
    Green --> CleanGreen["clean.green_taxi"]
    Yellow --> CleanYellow["clean.yellow_taxi"]
    Fhvhv --> CleanFhvhv["clean.fhvhv_taxi"]
    CleanGreen --> Features["Flink · online-taxi-features"]
    CleanYellow --> Features
    CleanFhvhv --> Features
    Features --> Output["Kafka · online-feature"]
    Output --> Sink["Kafka Connect · JDBC sink"]
    Sink --> Datamart["PostgreSQL · public.online_feature"]
```

### Flink clusters

The Flink Kubernetes Operator manages four application clusters in the `flink` namespace, one per `FlinkDeployment`. Each cluster has its own JobManager, TaskManager pods, and REST service. The diagram shows what the operator deploys for each application. [Flink Helm settings](helm/flink-operator/values.yaml)

```mermaid
flowchart TD
    Operator["Flink Kubernetes Operator"] -->|"Reconciles one resource per application"| Resource["FlinkDeployment"]
    Resource --> Manager
    subgraph Application["One Flink application cluster"]
        Rest["REST service and Web UI"] --> Manager["JobManager · Coordinates the job"]
        Manager -->|"Schedules subtasks"| Workers["TaskManager pods · Execute subtasks"]
    end
```

The [Flink Web UI](http://flink.localhost:8080) routes to the `online-taxi-features` application. This screenshot from an earlier run shows how the Flink UI displays a streaming job's operator graph.

![Flink job overview showing a running streaming job and its operator graph](assets/section4/image6.png)

### Deploy the online pipeline

1. Install the CFK operator, then apply the Confluent resources and topics using the [Confluent deployment guide](helm/confluent/README.md). Prepare the custom Kafka Connect image with the JDBC plugin and its pull Secret before applying the Connect resource.
2. Deploy the source Connect worker, ingress, and raw topics using the [Debezium deployment guide](helm/debezium/README.md). Fill in `.env` using [.env.example](.env.example), including `K8S_SOURCE_DB_HOST` so the Kubernetes worker can reach the host databases and the MongoDB replica-set address. Once both Connect workers are ready and the datamart table exists, start the generators and the connector registration services.

   ```bash
   docker compose -f docker-compose.source.yaml up -d --build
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

```mermaid
flowchart TD
    PO["Product owner"] --> Dashboard
    Analyst["Data analyst"] --> SQLLab

    subgraph Superset["Apache Superset"]
        Dashboard["NYC Taxi Monthly Operations dashboard"]
        SQLLab["SQL Lab"]
    end

    Dashboard -->|"Query public.team_a_monitoring_dashboard"| Datamart["Datamart PostgreSQL"]
    SQLLab -->|"NYC Taxi Datamart connection"| Datamart
    SQLLab -->|"Trino Query Engine connection"| Trino["Trino"]
    Trino -->|"datamart catalog"| Datamart
    Trino -->|"dwh and silver catalogs"| Lake["MinIO · data files<br/>Hive Metastore · table metadata"]
    Trino -->|"cassandra catalog"| Cassandra["Cassandra · Yellow Taxi source"]
```

Airflow's monthly dashboard DAG writes the aggregates used by the dashboard. Superset connects directly to the datamart for those charts and keeps its own users, dashboards, and connection settings in a separate metadata PostgreSQL database.

Prepare the Trino catalogs, Superset image, and required Secrets, then deploy in this order. [Trino k3d guide](helm/trino/README.md) · [Superset k3d guide](helm/superset/README.md)

```bash
helm upgrade --install trino helm/trino -n trino --create-namespace \
  -f helm/trino/values-k3d.yaml --wait --timeout 15m
helm upgrade --install superset helm/superset -n superset --create-namespace \
  -f helm/superset/values-k3d.yaml --no-hooks --wait --timeout 15m
kubectl exec -n trino deploy/trino-coordinator -- trino --execute 'SHOW CATALOGS'
kubectl get pods,ingress -n superset
```

Open [Superset](http://superset.localhost:8080) for the dashboard and SQL Lab, or use the [Trino UI](http://trino.localhost:8080) to inspect queries.

### Feast feature store

Feast serves the same feature definitions for training and inference. The PostgreSQL offline source is `public.online_feature`, which the Kafka Connect sink fills with Flink's windowed demand, fleet, flow, and trip-speed aggregates. Feast uses `window_end` as the feature event timestamp and keys features by pickup zone (`pulocationid`) and `taxi_type`.

```mermaid
flowchart TD
    Flink["Flink windowed features"] -->|"Kafka online-feature topic and JDBC sink"| History["PostgreSQL offline store · public.online_feature"]
    Scheduler["Airflow · feast_materialization_dag"] -->|"Every minute in the Compose setup"| Materialize["Feast · materialize-incremental"]
    History -->|"Read new feature rows"| Materialize
    Materialize -->|"Update latest features by zone and taxi type"| Redis["Redis online store"]

    Scientist["Data scientist · training notebook"] -->|"Entities and observation timestamps"| Offline["Feast Offline API · Arrow Flight"]
    Offline -->|"Point-in-time query"| History
    Offline -->|"Historical feature dataset"| Scientist

    Serving["Ride forecast API · model inference"] -->|"Pickup zone and taxi type"| Online["Feast Online API · HTTP"]
    Online -->|"Look up latest materialized features"| Redis
    Online -->|"Feature values for inference"| Serving
```

- **Training** uses `get_historical_features` via the Offline API on port `8815`. Feast retrieves features available at each observation timestamp so the training notebook can build a point-in-time dataset. [Taxi demand training notebook](src/development/notebooks/taxi_demand_training.ipynb)
- **Inference** uses `get_online_features` via the Online API on port `6566`. The forecast service retrieves the latest materialized features for a pickup zone and taxi type from Redis. [Ride forecast API](src/development/ride_forcaster_app/README.md)
- **Materialization** copies new feature rows from PostgreSQL to Redis. The Compose Airflow DAG runs `feast materialize-incremental` every minute through `DockerOperator`, using each run's data interval end as the cutoff. The first run can look back up to the feature view's 365-day TTL. Later runs resume from the last materialized position recorded in the Feast registry. [Feature store setup](src/development/feature_store/README.md)

Run `feast apply` to register the feature definitions in PostgreSQL before training, serving, or materializing. The optional Kubernetes chart deploys the two API services and expects the registry, offline PostgreSQL source, and Redis to be reachable. The scheduled materialization job is defined in the Compose Airflow DAG. [Feast API Helm chart](helm/feast-api/README.md)

## Jenkins - CI/CD pipeline

### Build, test, and publish images

The Jenkins controller runs on Kubernetes at [jenkins.localhost:8080](http://jenkins.localhost:8080). The Kubernetes plugin launches temporary `build-agent-group` pods with Python, uv, and a Docker-in-Docker sidecar. The `nyc-data-platform` folder contains a Pipeline job per configured module. Jobs load their module's `Jenkinsfile` from GitHub, run the checks defined there, and publish images to Harbor with per-job tags such as `1.42`.

1. Build the agent image using `src/jenkins/k8s-agent/Dockerfile` with `src/jenkins/k8s-agent` as its build context, and publish it to Harbor. Create the `jenkins` namespace and pull Secret, then create the application namespaces listed in `helm/jenkins/deployer-rbac.yaml` before applying that manifest. [Jenkins k3d guide](helm/jenkins/K3D.md)
2. Install the controller with its metrics overlay after the Prometheus Operator CRDs are available.

   ```bash
   helm upgrade --install jenkins helm/jenkins -n jenkins --create-namespace \
     -f helm/jenkins/values-k3d.yaml \
     -f src/observability/jenkins/values-prometheus.yaml \
     --wait --timeout 10m
   kubectl get pods,ingress,servicemonitors -n jenkins
   ```

3. Store the GitHub and Harbor credentials in Jenkins. For a fresh controller, set the Jenkins API variables from the [pipeline configuration guide](src/jenkins/SETUP.md#jenkins-credentials) and run the job creation script with the Harbor address reachable from the build pods.

   ```bash
   export JENKINS_URL=http://jenkins.localhost:8080
   export HARBOR_REGISTRY_URL=http://192.168.2.21:5000
   export HARBOR_IMAGE=192.168.2.21:5000/nyc-data-platform
   bash src/jenkins/create-pipelines.sh
   ```

For webhook-triggered builds, point GitHub at a reachable Jenkins URL ending in `/github-webhook/`. Verify a build in Jenkins and the published tag in Harbor. Apply application releases separately with the pinned image tags using Helm or `kubectl`. The streaming Jenkins job publishes the Compose job-init image. Build the operator-managed Flink runtime image with the [Kubernetes Dockerfile](src/online_pipeline/stream_engine/Dockerfile.kubernetes).

### Planned Kubernetes deployments

The current pipelines publish images to Harbor. The planned CD workflow will roll out selected images to Kubernetes after a successful push.

1. **Connect Jenkins to Kubernetes.** Run the deployment stage in a Kubernetes agent pod with Helm and `kubectl`. Use the `jenkins-deployer` service account with permissions in the target namespace.
2. **Set the release's image version.** Pass the exact Harbor repository and tag from the build that published the image. Set the chart's image values for that release. For example, Feast API uses `image.repository` and `image.tag`.
3. **Upgrade and verify the release.** Run `helm upgrade --install` with the target environment's values and the new image version. Wait for the rollout and confirm the workload is running the expected tag.

Use CD for selected long-running Kubernetes workloads. Airflow batch tasks launch fresh pods and read their image from `BATCH_PROCESSOR_IMAGE`, so a new task image can take effect without upgrading the Airflow release. With the current `IfNotPresent` policy, set the variable to the new versioned tag. For a moving `:latest` tag, Jenkins must publish it and task pods must use `image_pull_policy="Always"`. [Jenkins deployment permissions](helm/jenkins/K3D.md#jenkins-deployment-permissions)

## Monitoring and logging

### Metrics with Prometheus and Grafana

```mermaid
flowchart TD
    Cluster["Kubernetes · kubelet, kube-state-metrics, node exporter"] --> Prometheus
    Nginx["NGINX Ingress controller metrics"] --> Targets
    Jenkins["Jenkins Prometheus plugin · /prometheus/"] --> Targets
    Trino["Trino · JMX exporter"] --> Targets
    Superset["Superset StatsD metrics"] --> Exporter["StatsD exporter"] --> Targets
    Feast["Feast Online API · optional metrics endpoint"] -.-> Targets
    Targets["Application targets discovered through ServiceMonitors"] --> Prometheus["Prometheus · Scrape and store metrics"]
    Spark["Spark master, applications, worker, and Connect driver · optional"] -.->|"Static scrape targets"| Prometheus
    Prometheus -->|"PromQL data source"| Grafana["Grafana · Kubernetes and application dashboards"]
```

The `kube-prometheus-stack` chart runs the Prometheus Operator, Prometheus, and Grafana in `monitoring`. The stack collects Kubernetes and node metrics. Prometheus discovers application endpoints through `ServiceMonitor` objects labeled `release: prometheus-stack`. The Jenkins overlay enables its metrics plugin. Feast metrics require deployment of the Feast API and its optional online ServiceMonitor with the same label.

| Grafana dashboard | What it shows |
| --- | --- |
| Kubernetes dashboards | Node and workload resource usage using the stack's built-in dashboards |
| **NGINX Ingress Overview** | Request rate, 5xx responses, p95 latency, and active connections |
| **Jenkins Overview** | Build queue, results, duration, and executor activity |
| **Spark Cluster Overview** | Registered workers, running applications, JVM memory, and Spark Connect activity when the Spark overlay is enabled |

Use Grafana Explore to query the Trino, Superset, and optional Feast metrics in Prometheus.

Create the `monitoring` namespace and the `grafana-admin` Secret with the keys `admin-user` and `admin-password` before installation.

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm upgrade --install prometheus-stack prometheus-community/kube-prometheus-stack \
  --version 93.9.0 -n monitoring \
  -f helm/kube-prometheus-stack/values.yaml --wait --timeout 15m
kubectl apply -k src/observability/grafana
kubectl apply -k src/observability/grafana/jenkins
kubectl get pods,ingress -n monitoring
kubectl get servicemonitors -A -l release=prometheus-stack
```

For Spark monitoring, check that the published Compose metrics ports and Docker gateway address match the [Spark scrape overlay](helm/kube-prometheus-stack/values-spark.yaml). Add `-f helm/kube-prometheus-stack/values-spark.yaml` to the Helm command and apply the dashboard with `kubectl apply -k src/observability/grafana/spark`.

Open [Grafana](http://grafana.localhost:8080) and run the Prometheus query `up` in Explore to check each expected target. A value of `1` means Prometheus can scrape it. For missing Kubernetes targets, check the ServiceMonitor label, selected Service, and named metrics port.

### Centralized logging with the Elastic Stack

```mermaid
flowchart TD
    Apps["Kubernetes workloads · Airflow, Flink, Kafka, Jenkins, and other pods"]
    Apps -->|"Container stdout and stderr"| NodeLogs["Node container logs"]
    NodeLogs --> Filebeat["Filebeat DaemonSet · Collect logs and add Kubernetes metadata"]
    Filebeat -->|"Beats input on port 5044"| Logstash["Logstash · Parse log events"]
    Logstash --> Elasticsearch["Elasticsearch · Daily kubernetes-logs indices"]
    Elasticsearch --> Kibana["Kibana · Discover and Application Services Logs dashboard"]
```

Elastic Cloud on Kubernetes (ECK) manages Filebeat, Logstash, Elasticsearch, and Kibana. Filebeat reads Kubernetes container logs across namespaces and adds pod, container, and namespace metadata. Logstash extracts log levels when present and indexes events in Elasticsearch as `kubernetes-logs-YYYY.MM.dd`. In Kibana, the **Application Services Logs** dashboard shows log volume, counts by namespace, recent messages, and errors. [Logging stack guide and dashboard](helm/eck-stack/README.md#application-services-logs-dashboard)

```bash
bash helm/eck-stack/install.sh
kubectl get elasticsearch,kibana,beats,logstash -n logging
kubectl get pods,ingress -n logging
```

Open [Kibana](http://kibana.localhost:8080) and use the `elastic` account from the [logging stack guide](helm/eck-stack/README.md#kibana-login-credentials). In Discover, select or create a `kubernetes-logs-*` data view with `@timestamp` as the time field. Filter by `kubernetes.namespace: "flink"` or `kubernetes.namespace: "airflow"` to check application logs. For a live pod, use `kubectl logs -n <namespace> <pod> -c <container>`. Use Airflow task logs or Kibana after a task pod is removed, and `docker compose logs` with the matching Compose file for host services.
