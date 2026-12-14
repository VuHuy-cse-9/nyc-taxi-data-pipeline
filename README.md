# NYC Taxi Data Platform

The NYC Taxi Data Platform demonstrates how a technology company can help a New York City mobility customer compare monthly trip volumes and revenue, monitor current ride demand, and use trip data for analytics and machine learning.

## Contents

- [Business Problem](#business-problem)
- [Usage](#usage)
- [Architecture](#architecture)
- [Kubernetes setup](#kubernetes-setup)
  - [Infisical secret management](#infisical-secret-management)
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
  - [How Airflow DAG sync works](#how-airflow-dag-sync-works)
- [Monitoring and logging](#monitoring-and-logging)
  - [Metrics with Prometheus and Grafana](#metrics-with-prometheus-and-grafana)
  - [Centralized logging with the Elastic Stack](#centralized-logging-with-the-elastic-stack)

## Architecture

![NYC Taxi Data Platform architecture showing Kubernetes workloads and Docker Compose dependencies](assets/architecture.png)

[Editable draw.io diagram](assets/architecture.drawio) · [Earlier Compose architecture and C4 views](assets/architecture/README.md)


## Business Problem

In this scenario, a New York City mobility company works with transportation partners that cover Yellow Taxi, Green Taxi, and High Volume For-Hire Vehicles (FHVHV). Each partner records trips in its own system. The customer needs a consistent way to compare performance across the three services and track changes in demand between monthly reports.

Our role as the technology provider is to standardize the trip data and give the customer's teams three ways to use it.

| Business need | How the platform supports it |
| --- | --- |
| **Operations dashboards** | Operations teams use monthly trip counts and reported revenue to compare performance by service and pickup zone. Near-real-time views show where trip activity is changing during the day. |
| **Self-service SQL** | Product owners and analysts use SQL Lab to investigate changes in dashboard metrics, answer follow-up questions, and explore trip-level data. |
| **Feature APIs** | Data scientists retrieve historical features as of each observation time for analysis and model training. Applications retrieve the latest available features by pickup zone and service for application rules such as flagging unusually high demand and for model inference. |

The demo uses public NYC Taxi and Limousine Commission (TLC) trip records for monthly reporting and simulated partner feeds for streaming analytics and feature serving.

![C4 system context diagram showing NYC taxi data providers, the NYC Taxi Data Platform, product owners and data analysts, and data scientists or ML engineers](assets/readme-diagrams/business-system-context.png)

[Editable draw.io diagram](assets/readme-diagrams/business-system-context.drawio)

<!-- The batch pipeline uses public [NYC TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) for Yellow Taxi, Green Taxi, and High Volume For-Hire Vehicles (FHVHV). In the streaming pipeline, generators simulate Green Taxi trips in PostgreSQL, Yellow Taxi trips in Cassandra, and FHVHV trips in MongoDB. -->

## Usage

The platform provides two services for customer teams. Superset supports operational reporting and self-service SQL. The Feast APIs give data scientists and ML engineers access to historical features for training and latest features for inference. The batch and streaming pipelines supply the data and features behind these services.

### Superset · dashboards and SQL

The Superset home page lists the operations dashboard and live feature charts. The walkthrough shows how users move between the dashboard and SQL Lab.

<details>
<summary>Superset home page</summary>

[![Superset home page listing the NYC Taxi dashboard and live feature charts](assets/images/superset/superset-mainpage.png)](assets/images/superset/superset-mainpage.png)

</details>

[Watch the Superset walkthrough (MP4)](assets/images/superset/superset-demo.mp4)
  

https://github.com/user-attachments/assets/188c30c4-c341-4d81-b8c8-c31ba1b4b4c9


Product owners use the monthly dashboard to compare trip counts, reported revenue, fares, and pickup-zone activity across taxi services. Near-real-time charts help them follow current trip activity between monthly reports.

[![Superset dashboard showing taxi operations metrics](assets/images/superset/superset-dashboard.png)](assets/images/superset/superset-dashboard.png)

Data analysts use SQL Lab to investigate dashboard trends, answer follow-up questions, and explore the datasets behind the metrics. They use Trino to query dashboard aggregates in the PostgreSQL-backed datamart and explore the lakehouse catalogs.

[![Superset SQL Lab for querying the taxi data platform](assets/images/superset/superset-sqllab.png)](assets/images/superset/superset-sqllab.png)

### Feast API · features for data science and ML

The Feast Online API serves the latest materialized features by pickup zone and taxi type for inference and application rules. The Feast Offline API provides point-in-time historical features for analysis and model training. In Kubernetes, the Online API uses HTTP/JSON, and the Offline API supports Arrow Flight over gRPC and HTTP. Both HTTP APIs expose Swagger documentation.

![Feast Online API Swagger page with online feature retrieval endpoints](assets/images/feast-api/feast-online-swagger.png)

![Feast Offline API Swagger page showing the historical feature request and example entity timestamps](assets/images/feast-api/feast-offline-swagger.png)

See the [Feast feature store guide](src/development/feature_store/README.md) for setup and client usage details.

## Kubernetes setup

The local deployment runs on a single-node k3d cluster on a Linux Docker host. Kubernetes runs the pipelines and platform services. Docker Compose runs Harbor and the simulated source systems.

Start with the [Kubernetes setup guide](assets/docs/SETUP.md) for tool versions, resource estimates, and step-by-step commands. The deployment follows this order.

1. Create the k3d cluster, install NGINX Ingress, connect Harbor, and configure Infisical to sync image-pull credentials. [Cluster and platform setup](assets/docs/SETUP.md#1-create-the-k3d-cluster)
2. Build and push the pipeline images to Harbor, deploy the offline and online workloads, and verify batch and streaming output. [Pipeline setup](assets/docs/PIPELINES.md)
3. Deploy Trino, Superset, and Feast, then add monitoring, logging, and Jenkins CI/CD. [Analytics and operations setup](assets/docs/SERVICES.md)

### Infisical secret management

[Infisical](http://infisical.localhost:8080) stores shared deployment credentials for Harbor image pulls and service access to MinIO and the PostgreSQL datamart. The Infisical Secrets Operator authenticates with project-scoped machine identities and reconciles `InfisicalStaticSecret` resources into Kubernetes Secrets in the consuming namespaces. Workloads such as Spark, Trino, Airflow, and Kafka Connect use those Secrets at runtime.

[![Infisical Development environment showing storage and datamart secret keys with their values masked](assets/images/infiscal/secret-key-page.png)](assets/images/infiscal/secret-key-page.png)

[![Infisical project access control showing machine identities for Airflow, Kafka Connect, Spark, and Trino](assets/images/infiscal/machine-identity-page.png)](assets/images/infiscal/machine-identity-page.png)

Follow the Kubernetes setup guide to bootstrap Infisical, configure Universal Auth, and sync Harbor image-pull credentials. [Infisical setup](assets/docs/SETUP.md#3-set-up-infisical) · [Infisical chart and operator](helm/infisical/README-k3d.md)

## Offline pipeline

### Airflow DAG flow

#### How the DAGs fit together

The three monthly source DAGs ingest NYC TLC trip files and publish reusable ride-level datasets in the MinIO lakehouse. A team adds a datamart DAG when it needs to select, standardize, or aggregate those shared datasets for a specific use case. Team A's dashboard DAG is one example. It reads the validated trips and publishes monthly metrics to PostgreSQL for Superset.

[![Airflow source DAGs feed the shared MinIO lakehouse and the Team A PostgreSQL datamart](assets/readme-diagrams/airflow-dag-flow.png)](assets/readme-diagrams/airflow-dag-flow.png)

[Editable draw.io diagram](assets/readme-diagrams/airflow-dag-flow.drawio)

[![Airflow DAG list showing the taxi source, dashboard, and Feast materialization workflows](assets/images/offline-pipeline/airflow-dags.png)](assets/images/offline-pipeline/airflow-dags.png)

#### Source DAG example · Green Taxi

Each source DAG follows the same sequence. Airflow checks the monthly source file, then a Kubernetes task pod downloads it and uploads the raw Parquet file to MinIO. Preprocessing and validation task pods submit their work through Spark Connect. Both stages write Parquet datasets to the `data-warehouse` bucket.

[![The Green Taxi source DAG checks the TLC file, ingests raw Parquet, and runs Spark preprocessing and validation](assets/readme-diagrams/green-taxi-source-dag.png)](assets/readme-diagrams/green-taxi-source-dag.png)

[Editable draw.io diagram](assets/readme-diagrams/green-taxi-source-dag.drawio)

Each MinIO path shown is under the `nyc_taxi_dataset/` prefix in its bucket. For this example, the preprocessed Spark output is under `preprocessed_parquet_green_taxi/11_2025/` and the validated Spark output is under `validated_green_taxi/11_2025.parquet/`.

<details>
<summary>Green Taxi workflow and NYC TLC source data</summary>

[![Airflow graph for the Green Taxi batch DAG](assets/images/offline-pipeline/airflow-green-taxi-dag.png)](assets/images/offline-pipeline/airflow-green-taxi-dag.png)

[![NYC TLC trip record download page with monthly Parquet files](assets/images/offline-pipeline/nyc-taxi-data-website.png)](assets/images/offline-pipeline/nyc-taxi-data-website.png)

</details>

### Datamart use case · Team A dashboard

Team A needs monthly dashboard metrics by taxi type and pickup zone. Its `team_a_dashboard_k8s_dag` runs monthly and uses one sensor per source DAG to wait for successful validation for the same reporting month. The partition task prepares PostgreSQL independently. Once the three sensors and the partition task succeed, Spark reads the validated Parquet, aligns the fields used in the dashboard, and aggregates trip counts, revenue, average fare, distance, and duration.

[![Three same-month validation sensors and PostgreSQL partition preparation gate the Spark aggregation for the Team A dashboard](assets/readme-diagrams/team-a-dashboard-dag.png)](assets/readme-diagrams/team-a-dashboard-dag.png)

[Editable draw.io diagram](assets/readme-diagrams/team-a-dashboard-dag.drawio)

<details>
<summary>Team A dashboard DAG in Airflow</summary>

[![Airflow graph showing source sensors, partition creation, and Team A metric aggregation](assets/images/offline-pipeline/airflow-dashboard-dag.png)](assets/images/offline-pipeline/airflow-dashboard-dag.png)

</details>

The datamart stores one aggregate row per reporting month, taxi type, and pickup zone. Other teams can build their own datamart DAGs from the same validated trip datasets. [Kubernetes DAGs](src/offline_pipeline/orchestrator/dags/kubernetes)

Trino queries the lake and warehouse through Hive Metastore and exposes the datamart as a separate catalog.

### Spark cluster

The Apache Spark Kubernetes Operator manages a standalone master, one worker, and a long-running Spark Connect server in Kubernetes. Spark Connect hosts the driver, the master allocates executor resources on the worker, and the driver schedules tasks on the executor. The chart and resource manifests are in [helm/spark-kubernetes-operator](helm/spark-kubernetes-operator/README.md).

[![An Airflow task pod submits jobs to Spark Connect, and the standalone master allocates executors on the worker](assets/readme-diagrams/spark-cluster.png)](assets/readme-diagrams/spark-cluster.png)

[Editable draw.io diagram](assets/readme-diagrams/spark-cluster.drawio)

The Spark Master UI lists workers and applications. Open it locally with `kubectl -n computing-ns port-forward service/spark-cluster-master-svc 18081:8080`, then visit [http://localhost:18081](http://localhost:18081). The example below shows one registered worker.

![Spark Master UI showing one active worker and the running and completed application tables](assets/section3/image3.png)

### Deploy the offline pipeline

Follow the [offline deployment guide](assets/docs/PIPELINES.md#4-deploy-the-offline-pipeline) to build and publish the images, deploy storage, Spark, and Airflow, and verify a batch run.

## Online pipeline

### Streaming overview

[![Taxi database changes pass through Debezium, Kafka, and Flink, and the computed features are written to PostgreSQL](assets/readme-diagrams/streaming-overview.png)](assets/readme-diagrams/streaming-overview.png)

[Editable draw.io diagram](assets/readme-diagrams/streaming-overview.drawio)

The streaming pipeline turns changes in customer databases into demand, fleet mix, vehicle flow, and speed metrics. Superset queries the PostgreSQL datamart through Trino for its live feature charts. Feast queries the datamart through Trino and materializes the latest features into Redis for the Feast Online API. [Feast feature store](#feast-feature-store)

### Data sources and CDC

The demo simulates three customer companies. Each generator represents a company's application continuously inserting trips into its own database. The data platform captures those changes and publishes them to Kafka for analytics and feature computation. The company systems all run in Docker Compose for the demo. The platform's Cassandra connector also runs in Compose so it can access local CDC files.

[![The three simulated taxi providers publish Cassandra, PostgreSQL, and MongoDB changes to raw Kafka topics through Debezium](assets/readme-diagrams/data-sources-cdc.png)](assets/readme-diagrams/data-sources-cdc.png)

[Editable draw.io diagram](assets/readme-diagrams/data-sources-cdc.drawio)

- **PostgreSQL** enables `wal_level=logical`. Debezium uses `pgoutput`, the `debezium_green_taxi` replication slot, and a filtered publication for `public.green_taxi`.
- **MongoDB** runs a single-member replica set named `rs0`. It advertises `K8S_SOURCE_DB_HOST` so the source connector can open a change stream for `datasource3.fhvhv_taxi` from Kubernetes. A one-shot Compose service registers both source connectors through the Connect REST API. [Debezium deployment guide](helm/debezium/README.md)
- **Cassandra** enables `cdc_enabled: true` on the node and `cdc=true` on the Yellow Taxi table. The dashed arrow shows the file access the standalone connector needs for ongoing capture. The checked-in Compose file shares Cassandra's network namespace with the connector and mounts `cassandra_data` only on the database service, so the connector needs a shared mount to read the CDC files. [Source Compose configuration](local/docker-compose.source.yaml)

Use [Confluent Control Center](http://control-center.localhost:8080) to check broker and connector status and inspect the raw and clean taxi topics.

<details>
<summary>Confluent Control Center</summary>

[![Confluent Control Center overview showing broker, topic, and Connect status](assets/images/confluent/mainpage.png)](assets/images/confluent/mainpage.png)

[![Confluent topic list filtered to raw and clean taxi topics](assets/images/confluent/topic_page.png)](assets/images/confluent/topic_page.png)

</details>

### Flink jobs

Three PyFlink applications parse, validate, and normalize CDC records. Each writes to its own clean Kafka topic. The fourth consumes all three clean topics and computes demand, counts by taxi type, inflow and outflow, and trip-speed statistics over 60-second event-time windows that advance every 50 seconds.

[![Three Flink preprocessing jobs publish clean Kafka topics for the windowed feature job and PostgreSQL sink](assets/readme-diagrams/flink-jobs.png)](assets/readme-diagrams/flink-jobs.png)

[Editable draw.io diagram](assets/readme-diagrams/flink-jobs.drawio)

### Flink clusters

The Flink Kubernetes Operator manages four application clusters in the `computing-ns` namespace, one per `FlinkDeployment`. Each cluster has its own JobManager, TaskManager pods, and REST service. The diagram shows what the operator deploys for each application. [Flink Helm settings](helm/flink-operator/values.yaml)

[![The Flink Operator reconciles each FlinkDeployment into an application cluster with a REST service, JobManager, and TaskManager pods](assets/readme-diagrams/flink-clusters.png)](assets/readme-diagrams/flink-clusters.png)

[Editable draw.io diagram](assets/readme-diagrams/flink-clusters.drawio)

The [Flink Web UI](http://flink.localhost:8080) routes to the `online-taxi-features` application. This screenshot from an earlier run shows how the Flink UI displays a streaming job's operator graph.

![Flink job overview showing a running streaming job and its operator graph](assets/section4/image6.png)

### Deploy the online pipeline

Follow the [online deployment guide](assets/docs/PIPELINES.md#5-deploy-the-online-pipeline) to publish the Connect and Flink images, deploy streaming services, and verify that source events reach the datamart.

## Analytics and feature serving

### Superset dashboards and SQL Lab

Product owners use the **NYC Taxi Monthly Operations** dashboard to track trips, revenue, fares, and pickup-zone activity by month and taxi type. Data analysts use **SQL Lab** with the **Trino Query Engine** connection to explore the `datamart`, `dwh`, and `silver` catalogs.

[![Superset dashboards and SQL Lab query the PostgreSQL datamart and other data sources through Trino](assets/readme-diagrams/superset-sql-lab.png)](assets/readme-diagrams/superset-sql-lab.png)

[Editable draw.io diagram](assets/readme-diagrams/superset-sql-lab.drawio)

Airflow's monthly dashboard DAG writes the aggregates used by the dashboard. Superset queries the dashboard aggregates through Trino’s `datamart` catalog and keeps its own users, dashboards, and connection settings in a separate metadata PostgreSQL database.

Open [Superset](http://superset.localhost:8080) for the dashboard and SQL Lab, or use the [Trino UI](http://trino.localhost:8080) to inspect queries.

### Feast feature store

Flink computes taxi features and writes them to the PostgreSQL datamart through Kafka Connect. Feast reads those features through Trino and uses the same feature definitions for training and inference.

![Feast retrieves historical features through Trino for training and serves the latest features from Redis for inference](assets/readme-diagrams/feast-feature-store.png)

- **Training.** The Feast Offline API retrieves features as of each observation timestamp, so the training notebook uses only data available at that time.
- **Inference.** An hourly Airflow job loads the latest features into Redis. The Feast Online API looks them up by pickup zone and taxi type.

## Jenkins - CI/CD pipeline

A GitHub push can trigger Jenkins to check the changes and prepare an update for Airflow, Spark, or Flink.

![Three Jenkins workflows after a GitHub push. Airflow validates and syncs DAG files, Spark tests and publishes the batch image for Airflow tasks, and Flink tests and publishes its image for a Helm upgrade.](assets/readme-diagrams/jenkins-cicd.png)

- **Airflow DAG.** Jenkins checks Python syntax and publishes a versioned copy of the DAG files to Airflow's shared volume. [How Airflow DAG sync works](#how-airflow-dag-sync-works)
- **Spark job.** Jenkins runs preprocessing tests and pushes a versioned batch processor image to Harbor. Update the image reference in Airflow so the next task pod runs the new job code. [Airflow batch image setup](helm/airflow/README-k3d.md#build-image-for-airflow-tasks)
- **Flink job.** Jenkins runs schema contract tests and pushes the Kubernetes image to Harbor. A Helm upgrade applies the new image to the Flink deployments. The Jenkinsfile limits automatic upgrades to `main`. Builds on `dev` use a manual Helm upgrade. [Flink deployment guide](helm/flink-operator/README.md)

[Jenkins setup](src/jenkins/SETUP.md) · [Editable draw.io diagram](assets/readme-diagrams/jenkins-cicd.drawio)

### How Airflow DAG sync works

The DAG sync job starts a temporary Jenkins agent pod in `orchestrator-ns`. The agent and Airflow's DAG processor both mount the `airflow-dags` persistent volume claim at `/opt/airflow/dags`. A file the agent writes there is visible to the DAG processor through the same mount.

![Jenkins copies validated DAG files to a commit-specific release on the shared Airflow volume, then switches the current link. The Airflow DAG processor reads the release through that link.](assets/readme-diagrams/airflow-dag-sync.png)

1. **Check out and validate.** The agent checks out the Git revision and checks the Python syntax of the Kubernetes DAG files.
2. **Publish the revision.** The agent copies the validated files into a staging directory on the shared volume. Once the copy is complete, it moves the directory to `releases/<git-sha>/` and switches the `current` symlink in one operation. Airflow continues reading the previous release until that switch.
3. **Load the new DAGs.** Airflow's DAG processor scans `/opt/airflow/dags/current` and discovers the updated files on its next scan. DAG-only updates use the shared volume directly, so they can go live without rebuilding the Airflow image or running a Helm upgrade.

[DAG sync setup and rollback](DAG_SYNC.md) · [Editable draw.io diagram](assets/readme-diagrams/airflow-dag-sync.drawio)

## Monitoring and logging

### Metrics with Prometheus and Grafana

![Kubernetes and service metrics, including Kafka, Flink, and Spark, flow through Prometheus to Grafana.](assets/readme-diagrams/prometheus-grafana-metrics.png)

Prometheus collects node, workload, and application metrics from Kubernetes. Most application targets use a `ServiceMonitor` labeled `release: prometheus-stack`. The Spark overlay discovers pods directly by their Kubernetes labels. Grafana uses Prometheus as its data source.

- **Kafka and Debezium.** Prometheus scrapes JMX metrics from Kafka brokers and Kafka Connect in `message-queue-ns`. A separate exporter reads the Debezium Connect REST API to report connector and task health. [Kafka and Connect monitoring configuration](src/observability/metrics/application-metrics.yaml)
- **Flink.** The streaming Helm chart enables metrics by default. The `taxi-flink-metrics` ServiceMonitor discovers the operator and the JobManager and TaskManager endpoints in `computing-ns`. The chart also installs the Flink dashboard in Grafana. [Flink monitoring setup](helm/flink-operator/README.md#prometheus-metrics-and-grafana)
- **Spark.** The Prometheus Spark overlay scrapes the master, worker, and Spark Connect driver in `computing-ns`. The master also exposes application metrics. [Spark scrape configuration](helm/kube-prometheus-stack/values-spark.yaml)

| Grafana dashboard | What it shows |
| --- | --- |
| **Kafka Broker Overview** | Broker scrape health, connections by listener, JVM heap, CPU, and memory |
| **Debezium Connect Overview** | Connect REST health, connector and task states, and failure counts |
| **NYC Taxi Flink Overview** | Records in and out per second, stable and failed deployments, and TaskManager JVM heap |
| **Spark Cluster Overview** | Workers, running and waiting applications, worker resources, and Spark Connect activity |
| Kubernetes dashboards | Node, namespace, and workload resource usage |
| **NGINX Ingress Overview** | Request rate, 5xx responses, p95 latency, and active connections |
| **Jenkins Overview** | Build queue, results, duration, and executor activity |
| **Datamart PostgreSQL Overview** | Database availability, connections, transactions, cache hits, and row activity |
| **Trino Overview** | Coordinator scrape health, query activity, memory reservation, and JVM heap |
| **Apache Superset Overview** | StatsD exporter health and Superset metrics when StatsD is enabled |

Open [Grafana](http://grafana.localhost:8080) and query `up` in Explore to confirm Prometheus can scrape the expected targets. Feast Online API metrics are also available in Explore when its ServiceMonitor is enabled. [Monitoring setup](assets/docs/SERVICES.md#7-install-monitoring) · [Editable draw.io diagram](assets/readme-diagrams/prometheus-grafana-metrics.drawio)

[![Grafana data-platform folder listing the service dashboards](assets/images/grafana/grafana-dashboard-mainpage.png)](assets/images/grafana/grafana-dashboard-mainpage.png)

<details>
<summary>Grafana dashboards for PostgreSQL and Trino</summary>

[![Grafana datamart dashboard showing PostgreSQL connections and transactions](assets/images/grafana/grafana-postgres-datamart-dashboard.png)](assets/images/grafana/grafana-postgres-datamart-dashboard.png)

[![Grafana Trino dashboard showing query counts, execution times, and JVM memory](assets/images/grafana/grafana-trino-dashboard.png)](assets/images/grafana/grafana-trino-dashboard.png)

</details>

### Centralized logging with the Elastic Stack

![Filebeat reads Kubernetes container logs on each node and sends them to Elasticsearch for browsing in Kibana.](assets/readme-diagrams/elastic-stack-logging.png)

Elastic Cloud on Kubernetes (ECK) manages Filebeat, Elasticsearch, and Kibana. Filebeat runs on each node and sends container stdout and stderr directly to Elasticsearch. The ingest pipeline fills in missing Kubernetes metadata, extracts log levels when present, and indexes events in daily `kubernetes-logs-YYYY.MM.dd` indices.

Open [Kibana](http://kibana.localhost:8080), select the `kubernetes-logs-*` data view in Discover, and filter by namespace and pod name. Use `message-queue-ns` for Kafka and Kafka Connect, and `computing-ns` for Flink and Spark. The **Application Services Logs** dashboard shows log volume, recent messages, and errors across namespaces. [Logging setup and dashboard](helm/eck-stack/README.md#application-services-logs-dashboard) · [Editable draw.io diagram](assets/readme-diagrams/elastic-stack-logging.drawio)

[![Kibana Application Services Logs dashboard showing log volume, namespace counts, and recent Kubernetes logs](assets/images/kibana/kibana-dashboard.png)](assets/images/kibana/kibana-dashboard.png)
