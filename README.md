# NYC Taxi Data Platform

## Architecture

The overview shows how taxi data moves from customer databases through batch and streaming workloads, and how consumers reach the platform through NGINX Ingress. The group boundaries show which services run in Kubernetes and which run in Docker Compose.

[![NYC Taxi Data Platform architecture showing customer systems, Kubernetes workloads, and Docker Compose services](assets/architecture.png)](assets/architecture.png)

[Editable draw.io diagram](assets/architecture.drawio) · [C4 context, container, and component views](assets/architecture/README.md)

## Table of Contents
- [Section 1: Dataset](#section-1-dataset)
- [Section 2: Architecture Overview](#section-2-architecture-overview)
- [Section 3: Offline Pipeline](#section-3-offline-pipeline)
- [Section 4: Online Pipeline](#section-4-online-pipeline)
- [Section 5: Conclusion](#section-5-conclusion)

## Section 1: Dataset

### a) Overview

The **NYC Taxi dataset** is a large public transportation dataset released by the NYC Taxi & Limousine Commission(TLC). It captures detailed trip-level records for licensed vehicles operating in **New York City**, and it is widely used for data engineering, analytics, transportation research, and machine learning benchmarking.

The dataset is typically divided into three major trip types:

| **Vehicle Type** | **Description** |
| --- | --- |
| 🚕 **Yellow taxi** | • Represents traditional street-hail taxis that mainly operate in **Manhattan** and at major airports.
| |• Trips are usually shorter and denser in central business districts.
| |• Contains detailed fare breakdowns (tax, tolls, surcharges). |
| 🚕 **Green Taxi** | • Also called **Boro taxis**, designed to improve service in outer boroughs (Brooklyn, Queens, Bronx, Staten Island).
| |• Schema is almost identical to Yellow Taxi, with minor differences in some historical fields.
| |• Useful for studying geographic service coverage and demand outside Manhattan. |
| 🚕 **For-Hire Vehicles (FHV)** | • Includes dispatch-based vehicles such as ride-hailing and black car services.
| |• Focuses more on dispatch and location information rather than fare breakdown.
| |• Often used to analyze mobility patterns and platform-based transportation demand. |

### b) Schemas

Yellow & Green Taxi

| Feature name | Description | Value type |
| --- | --- | --- |
| vendor_id | Provider that recorded the trip | categorical (int/string) |
| pickup_datetime | Trip start timestamp | timestamp |
| dropoff_datetime | Trip end timestamp | timestamp |
| passenger_count | Number of passengers | integer |
| trip_distance | Trip distance in miles | float |
| ratecode_id | Rate type applied (standard, JFK, etc.) | categorical (int) |
| store_and_fwd_flag | Whether record was stored before sending | boolean/string |
| pickup_location_id | TLC taxi zone ID for pickup | integer |
| dropoff_location_id | TLC taxi zone ID for dropoff | integer |
| payment_type | Payment method (cash, card, etc.) | categorical (int) |
| fare_amount | Base fare | float |
| extra | Extra surcharges | float |
| mta_tax | MTA tax amount | float |
| tip_amount | Tip paid | float |
| tolls_amount | Tolls paid | float |
| improvement_surcharge | TLC improvement fee | float |
| total_amount | Total trip cost | float |
| congestion_surcharge | Congestion pricing fee | float |

For-Hire Vehicle (FHV)

| Feature name | Description | Value type |
| --- | --- | --- |
| dispatching_base_num | TLC base license number | string |
| affiliated_base_num | Affiliated base (if any) | string |
| pickup_datetime | Trip pickup timestamp | timestamp |
| dropoff_datetime | Trip dropoff timestamp | timestamp |
| pickup_location_id | Pickup taxi zone | integer |
| dropoff_location_id | Dropoff taxi zone | integer |
| sr_flag | Shared ride indicator | boolean/int |

### c) Online Feature

Beside provided features above, we further compute **real-time (or near-real-time) derived features** computed from trip streams of the NYC Taxi dataset. These features would be useful for Demand forecasting & surge prediction, Mobility pattern analysis, etc.

| **Feature** | **Description** | **Implementation** |
| --- | --- | --- |
| Demand per Zone | Total of demand in a zone over a period of time. | Count num requests within a pulocationid using sliding Window. |
| Fleet Composition per Zone | Proportion of vehicle types currently active in a zone. This can indicate whether this region a 1) Tourist areas (more Yellow) 2) Outer boroughs (more Green/FHV) or 3) App-based dominance (FHV share rising) | % of Green, Yellow, FHV vehicles in a zone over last period of time. |
| Net Flow of Vehicles Between Zones | Directional movement signal indicating whether vehicles are accumulating or leaving an area. E.g Negative flow = vehicles leaving (potential shortage), positive = influx. | For each zone pair (origin → destination): Compute Net flow = (Outgoing trips) - (Incoming trips) over last hour. |
| Congestion Proxy via Recent Trip Speeds | Real-time congestion indicator derived from observed travel speeds. For example, Low average speed → high congestion. | Compute average speed of completed trips (distance / duration) ending in last 30 min in a zone. |


## Section 2: Architecture Overview

This system comprises three main components

### **a) Data sources**:

![Figure 2: Data sources Architecture.](assets/section2/image1.png)

Figure 2: Data sources Architecture.

This component contains:  1) **Websites** for us to download dataset, 2) Three databases that we simulate the providers of each source (green, yellow, for hire vehicle) are independent, and each use their owned database. The architecture is illustrated in the figure. For the database, specifically, we simulate:

1. PostgreSQL for Green Taxi provider.
2. Cassandra for Yellow Taxi provider.
3. MongoDB for For-Hire-Vehicle (FHVHV) provider.

Our system should utilize both 1) offline dataset, that Websites has stored, compressed for all three sources, and 2) Capture real-time data that constantly insert into their database, so we can compute online features.


### b) Offline Pipeline

![Figure 3: Overview of offline data pipeline.](assets/section2/image2.png)

Figure 3: Overview of offline data pipeline.

In this component, we design a workflow that ingests offline data on the website, and step by step inserting and transforming them into Data Lake (Bronze), Data warehouse (Silver), and finally data mart (golden), where data analyst team could visualize and bring value to business.

Specifically, we utilize Airflow as an orchestration while all the computation is based on Apache Spark. The data at bronze and silver are stored on Minio in Parquet format for storage optimization. At the final stage, we ingest the datamart in PostgreSQL, so data could be fetched data faster. Additionally, we use Feast (Feature Store) as an abstraction layer on top of the datamart, enabling ML engineers to access features through a consistent API without needing to know the underlying data infrastructure.

Business-targeted users (e.g Data Analyst Team) could use their Visualization tool (e.g Superset) to fetch data from PostgreSQL. Development users could inspect, fetch data in Data Lake, Data Warehouse, or even PostgreSQL via Trino Query Engine.

### c) Online pipeline

This component aims at streaming data (which constantly inserts into Source databases), parsing, transforming, computing online features in real-time, then inserting it into online feature table within Data Mart.

![image.png](assets/section2/image3.png)
Figure 4: Overview of online data pipeline.

Specifically, given records constantly inserted into source databases (PostgreSQL, MongoDB, and Cassandra), we use Debezium - a platform for change data capture - to capture recent new record with its content and insert into Raw-x-topic.

Given messages within a topic, we design a streaming computation pipeline based on Flink, to fetch messages from topic, parsing message with my desired format, computing online feature using window aggregation technique, joining multiple sources before inserting it back into online-feature-topic.

Finally, we use Kafka Connect as a sink connector to insert online-feature records into datamart.


## Section 3: Offline Pipeline

## Local Docker image registry (Harbor)

Use Harbor for development images that Jenkins builds and deploys on this Docker host. Harbor stores image layers locally, avoiding a Docker Hub upload and download for each build. The setup below uses HTTP and is intended for a single development machine. The repository wrapper uses Docker Compose v2.20 or newer.

1. Download the **online installer** for a Harbor release from the [official Harbor releases](https://github.com/goharbor/harbor/releases) and extract it to `src/harbor/installer/`. The installer uses Docker Compose to generate and run Harbor's service stack.
2. Copy `src/harbor/harbor.yml` to `src/harbor/installer/harbor.yml`. Change both placeholder passwords before installing. The configured data directory is `assets/volumes/harbor`, which is ignored by Git and persists across container restarts.
3. Configure the Docker Engine on this host to allow the local HTTP registry by adding `"localhost:5000"` to the `insecure-registries` array in `/etc/docker/daemon.json`. Preserve any existing settings, then restart Docker. If Jenkins connects to a different Docker host, apply the setting on that host instead.
4. Run Harbor's installer once to generate its Compose stack and initialize configuration:

   ```bash
   cd src/harbor/installer
   sudo ./install.sh
   ```

   After the installer completes, manage Harbor from the repository root with the checked-in Compose wrapper:

   ```bash
   docker compose -f docker-compose.harbor.yaml ps
   docker compose -f docker-compose.harbor.yaml up -d
   docker compose -f docker-compose.harbor.yaml down
   ```

   `docker-compose.harbor.yaml` contains Harbor's generated v2.15.5 service stack with config paths adjusted for running it from the repository root. Keep `src/harbor/installer/` in place. If you upgrade Harbor or regenerate its Compose file, update this root file from the newly generated stack as well. Do not use `down -v` unless you intend to remove Harbor's named volumes.

   The Harbor portal is at `http://localhost:5000`. Sign in as `admin` with the password set in `harbor.yml`, then create the `nyc-data-platform` project.

Jenkins uses the host Docker socket (`/var/run/docker.sock`), so build and push to `localhost:5000/nyc-data-platform/<image>:<tag>` from its pipeline. For example:

```bash
docker login localhost:5000
docker build -t localhost:5000/nyc-data-platform/ride-forecaster:dev .
docker push localhost:5000/nyc-data-platform/ride-forecaster:dev
```

The Jenkins Compose service builds a small image with the Docker CLI and adds the configured Docker group ID so Jenkins can use the mounted socket. Set `DOCKER_GID` in the environment used by Compose to the host socket's group ID (`stat -c '%g' /var/run/docker.sock`). Add Harbor credentials to Jenkins Credentials and use them for `docker login` in the pipeline. Deployments on this same Docker host can pull the same `localhost:5000/...` reference. For use by other machines, configure Harbor with HTTPS and a resolvable hostname; `localhost` only refers to the machine issuing the registry request. Harbor's installer and HTTP registry setup follow the [official installation guide](https://goharbor.io/docs/main/install-config/run-installer-script/).

### A. Overview

In this section, we would start up these services:

Storage Layer:

1. Minio: An object storage, that we would store data for our data lake, and data warehouse.
2. Datamart: This is a PostgreSQL, that we would store both data transformed from warehouse, and online features.

Compute Layer:

1. Spark Cluster: We host a Spark cluster so the orchestrator can submit tasks.
2. Trino, Hive Metastore, and its metadata database: a query service for the development team to fetch data from all stages (data lake, data warehouse, and data mart).

Orchestrator:

1. Airflow: We host Airflow as an orchestrator.

### B. Setup

Start source services first so the shared network exists. The development stack provides Hive Metastore, which Spark uses; then start the offline pipeline and Airflow together:

```cpp
docker compose -f docker-compose.development.yaml up -d
docker compose -f docker-compose.offline.yaml up -d
```

### C. Components in details

#### 🌿 Minio

The way I setup Minio is in `docker-compose.offline.yaml` file, service name `minio` .

Recently, Minio has been from open to closed source. Therefore, I use image `minio/minio:RELEASE.2025-01-20T14-49-07Z-cpuv1` , which is an open-source version.

I binds volume from a host path `./assets/volumes/minio/data`, so that data could persist during our development. Feel free to convert it into Docker volume.

In the environment file (.env), I currently set the login account for minio as `minio_access_key` (account) and `minio_secret_key` (password).

After that, please create two buckets named `data-lake` (data lake) and `data-warehouse` (data warehouse). Orchestration’s workflow would need these buckets to ingest data in.

The whole process would result like in the figure below:

![Figure: Minio object storage for data lake and data warehouse.](assets/section3/image1.png)

Figure 5: Minio object storage for data lake and data warehouse.

#### 🌿 Data Mart

1. **Configuration**

The way I setup datamart is in `docker-compose.offline.yaml` file, service name `datamart_db` where PostgreSQL is used as a database for datamart.

Similar to Minio, I bind local host path to service `./assets/volumes/datamart_db` so that data could persist for development. Service is opened on port 5434, and other info you could see in environment file. You could connect to datamart via any database Connection Software (e.g DBeaver).

After connecting to database, I create three tables for each data sources. Below code is the SQL Green Taxi tables. You could locate other Table’s SQL at `src/offline_pipeline/batch_engine/database/sql/datamart`.

These trip-level tables are retained for existing Feast definitions. The current offline Airflow workflow writes dashboard aggregates to `team_a_monitoring_dashboard`; it does not write new rows to the trip-level tables.

```sql
CREATE TABLE green_taxi_mart (
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP,
    trip_miles NUMERIC(10, 2),
    pulocationid INTEGER,
    dolocationid INTEGER,
    passenger_count INTEGER,
    fare_amount NUMERIC(10, 2)
) PARTITION BY RANGE (pickup_datetime);

CREATE TABLE green_taxi_mart_default PARTITION OF green_taxi_mart
    DEFAULT;
```

b. Partitioning

Since NYC taxi dataset is pretty large (several GB for each month), and update monthly (data organizes in month on website), I decide to partition the table for Green, Yellow, and Fore-hire-vehicle by month as well. To be more specific, I use `range partitioning` on `pickup_datetime` to forward record for their corresponding month’s partition.

```sql
CREATE TABLE green_taxi_mart (
    pickup_datetime TIMESTAMP,
        ...
) PARTITION BY RANGE (pickup_datetime);

// Example only, you don't have to create this partition
CREATE TABLE green_taxi_mart_2025_07 PARTITION OF green_taxi_mart
    FOR VALUES FROM ('2025-07-01') TO ('2025-08-01');
    
CREATE TABLE green_taxi_mart_default PARTITION OF green_taxi_mart
    DEFAULT;
```

*(\*) Note: In the orchestration’s workflow, I have created a task that would check and create corresponding partition for the data.*

c. Other

There would be a table for online feature. This table would be automatically created by Kafka connector. For illustration purpose, I add the table schemas for online feature table below:

<!-- TODO: Add table sql for online feature table. -->

#### 🌿 Trino Query Engine

📔 **What is it used for?**

Trino is a distributed query engine that is widely used in the industry. In this system, besides scalability, Trino is mainly used to connect multiple data systems from one place, especially:

- Parquet files on Minio
- PostgreSQL (datamart)

Because of that, the development team does not need to switch between multiple query clients (for example, Spark client for Minio parquet and PostgreSQL client for datamart). Trino provides a unified query layer and also helps DevOps/DBA teams monitor query activity.

🛠️ **Configuration**

The Trino platform in this project contains three components (configured in `docker-compose.development.yaml`):

1. Trino Query Engine
2. Hive Metastore
3. Metastore DB (PostgreSQL)

Trino uses Hive Metastore to store metadata about connected sources (for example, S3/Minio and PostgreSQL connection information). Hive Metastore itself persists metadata in Metastore DB.

Trino has three catalogs for offline data: `dwh` reads Delta tables that remain in the warehouse, `silver` reads validated Parquet from MinIO through Hive Metastore, and `datamart` reads PostgreSQL. New preprocessing output is Parquet. Catalog settings are in `src/development/trino/catalog/`. The Trino service receives MinIO and datamart connection values from the root `.env` through Compose; keep those credentials out of catalog files.

Currently, Trino runs in standalone mode (single service acting as both coordinator/master and worker). In production, it is recommended to separate master/coordinator and worker nodes.

You can verify Trino connectivity using a database client such as DBeaver.

Validated files are plain Parquet, so register their shared schemas through Hive Metastore. The Delta Lake `dwh` catalog continues to serve existing Delta tables. Start the stack with `docker compose -f docker-compose.development.yaml up -d`, then run the included registration script:

```bash
docker compose -f docker-compose.development.yaml exec trino trino --file /etc/trino/sql/register_validated_tables.sql
```

The script creates `silver.nyc_taxi.validated_green_taxi`, `validated_yellow_taxi`, and `validated_fhvhv`, pointing at the corresponding `validated_*` prefixes in the `data-warehouse` bucket. For example:

```sql
SELECT * FROM silver.nyc_taxi.validated_green_taxi LIMIT 10;
SELECT * FROM datamart.public.team_a_monitoring_dashboard LIMIT 10;
```

The `silver` catalog scans monthly Parquet directories recursively. These tables expose the common dashboard columns; use Spark or the existing Delta catalog when you need additional source-specific fields. The PostgreSQL catalog can also list other datamart tables under `datamart.public`.
![run-command-create-schemas-and-table](assets/section3/image8.png)


(\*) Note: You can do the same steps through DBeaver, then visualize the data directly in DBeaver as well:
![trino-through-debeaver](assets/section3/image9.png)


### 🌿 Spark Cluster

📔 **Overview**

![Figure: Spark cluster component.](assets/section3/image2.png)

Figure 6: Spark cluster component.

Spark is a distributed compute engine maintained by Apache. In our system, I host a spark cluster handle computation from tasks that are submitted by Airflow.

The cluster has a standalone master and worker, plus a Spark Connect server. The master allocates work to workers, while the Connect server accepts remote PySpark clients and runs their Spark driver.

🛠️ **Configuration**

The setup is in `docker-compose.offline.yaml` under `spark-master`, `spark-worker`, and `spark-connect`. The cluster services use the shared `apache/spark:4.0.2-java21` image. The batch-engine client uses a Python image with `pyspark-client`, so it does not need a local Spark runtime or Java.

If it starts successfully, you could visualize spark monitoring dashboard at `localhost:8080`

![Figure: Spark monitoring dashboard.](assets/section3/image3.png)

Figure 7: Spark monitoring dashboard.

*(\*) Note: For the development purpose, I only use a single worker. Feel free to add more workers if you need.*

🚃 **Implementation details**

At the preprocessing stage, I do several tasks:

- Filling default value for missing fields.
- Categorize/Format values to our values for clarity. E.g for green data’s trip type, I transform index (1, 2) into meaningful string (STREET_HAIL, DISPATCH).
- Create new features: e.g trip_duration_seconds is computed from pickup_datetime and dropoff_datetime.
- Drop unused columns: e.g ehail_fee in Green Taxi.

For more information, you could see at (`src/offline_pipeline/batch_engine/preprocess`). The validation stage then does:

- Filtering out only valid records: 1) records with trip durations > 100s or 2) trip_miles > 0, and 3) client has paid for the trip (fare_amount), 4) pickup_datetime is not null.
- Drop duplicate records.
- Select only informative features.

For more information, you could see at (`src/offline_pipeline/batch_engine/validate`). It writes Parquet files to MinIO under `nyc_taxi_dataset/validated_<taxi_dataset>/<MM>_<YYYY>.parquet`. The dashboard job reads those validated files, computes zone/month features, and writes the aggregate rows to PostgreSQL.

🔥 **Utilizing built-in function**

Preprocessing, validation, and dashboard aggregation use built-in PySpark expressions rather than custom UDFs. Spark can optimize these lazy transformations before execution.

🚕 **Connecting to data storage**

Spark Connect runs the Spark driver and storage configuration on the server side. The Python client connects to `sc://spark-connect:15002`; MinIO and JDBC connector JARs are loaded on the server/cluster.

```python
def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder.remote("sc://spark-connect:15002")
        .appName("BatchProcessingApp")
        .getOrCreate()
    )
```

#### 🌿 Airflow

📔 **Overview**: 

Airflow is an orchestration platform that is widely used in the industry. In our system, I use it as an orchestration platform to run offline data pipeline. 

🛠️ **Configuration**

I currently use Airflow version 3.1.7, the recently up-to-date version of Airflow. By default, Airflow binds three volumes to local host. We only need to care about volume dag binding at `src/offline_pipeline/orchestrator/dags` folder. This is the place where I put all dags code.

If you run Airflow successfully, you could access Airflow at [`localhost:8085`](http://localhost:8085) . The login information is `airflow` for both username and password.

![Figure: Airflow’s DAG Dashboard](assets/section3/image4.png)

Figure 8: Airflow’s DAG Dashboard

Since task within pipeline bases on 🐋 **DockerOperator**, please build the docker image so that it can use by run the command:

```bash
cd src/offline_pipeline/batch_engine
docker build -t doan-batch_processor:latest .
```

To run pipeline for a source for a whole 2025, click a dag (e.g green_taxi_dag), click Trigger (top right), select options in the figure below:

![Figure: Airflow backfilling for Green Taxi DAG in 2025.](assets/section3/image5.png)

Figure 9: Airflow backfilling for Green Taxi DAG in 2025.

After that, Airflow would schedule and run backfill for every month in 2025 for Green Source.

❓ **Single or multiple pipelines**: 

First of all, I create a pipeline for each data source for several reasons. Compared to merging a tasks of all source within a pipeline, I found that this bring several benefits:

1. **clarity**: We could design task for each source in details without overwhelming a whole big pipeline.
2. Re-run facilitation: We could trigger pipeline for each source independently.
3. Easing for scheduling: If website uploads data for each source at different time of month, splitting them allow us to schedule each pipeline independently.
4. Monitoring: We could view which source’s pipeline has problems, instead of looking into a single big pipeline.
5. Space for development: Airflow allows us to merge result from multiple pipeline it we require.

**❓ Single or multiple tasks**

![Figure: Splitting pipeline into multiple steps helps us design a complex pipeline.](assets/section3/image6.png)

Figure 10: Splitting pipeline into multiple steps helps us design a complex pipeline.

Second, I consider whether I should merge tasks to single unified one, or split them for clarity. Compared to merging, I found that splitting them by its responsibility bringing us several benefits:

1. Facilitating for retrying task: If a task within a pipeline fail (e.g intermediate task), instead of running a whole pipeline (e.g ingestion, then computation), we only need to retry that task and continue.
2. Facilitating for monitoring: Airflow internally monitors task’s status (number of success, fail, or running). Splitting task helps us analyze tasks’s statistics, predict errors, and give probable solution on time.
3. Adding additional steps: What if we should extend pipeline features (e.g adding data validating, security check)? Merging task requires us to update the code (what if we don’t maintain the code) while adding a single task, update dependencies between tasks is more preferable.

**❓ Scheduling**

Finally, which date time should I run the pipeline? I decide to **schedule pipeline monthly** for several reason:

1. Data of each source is updated by month [Figure](assets/section3/image7.png).
2. Development team could run a single month for testing purposes.
3. Airflow allows us to run backfilling if we need (e.g Development team updates new transformation code). 

To do this, I setup schedule parameter in DAG:

```python
with DAG(
    dag_id="green_taxi_dag",
    default_args=default_args,
    description="Run green taxi batch job via Docker",
    start_date=datetime(2025, 1, 1),
    schedule="@monthly",
    catchup=True,
    tags=["batch", "docker"],
) as dag:
```

Figure: NYC taxi dataset for each taxi types in 2025

*(\*) If we know, the date the source is uploaded, we could further specify the date to run DAG.*

🚞 **Pipeline’s tasks**

Each source DAG writes one taxi type to silver. A separate dashboard DAG waits for the matching monthly validation task from all three source DAGs, then reads all three silver datasets and writes one set of business metrics to the dashboard table.

Each taxi source DAG has these tasks:

| **Task name** | **Description** | **Operator** |
| --- | --- | --- |
| Check X url | Check whether the data of that day have been uploaded. | PythonOperator |
| run_ingestion_X | Check parquet have already exist in data lake. If not, download data from website, and upload it to data lake. | DockerOperator |
| run_preprocess_X | Normalize source fields and write a monthly Parquet dataset to MinIO. | DockerOperator |
| run_validate_X | Filter invalid trips, remove duplicates, and write validated Parquet to MinIO. | DockerOperator |

The dashboard DAG has one cross-DAG sensor per taxi source, a task to create the PostgreSQL reporting-month partition, and one Spark aggregation task. The source DAGs remain monthly; each sensor waits for the corresponding source DAG run with the same monthly data interval. Airflow's **Dag Dependencies** view shows these sensor links between the source DAGs and `team_a_dashboard_dag`.

Preprocessed Parquet datasets are stored under
`nyc_taxi_dataset/preprocessed_parquet_<taxi_dataset>/<MM>_<YYYY>`. Validation writes
Parquet under `nyc_taxi_dataset/validated_<taxi_dataset>/<MM>_<YYYY>.parquet`.
Only the dashboard job writes feature rows to PostgreSQL. The
`team_a_monitoring_dashboard` table has one row per report month, taxi type, and
pickup zone, with six metrics: total trips, total base fare revenue, average
base fare per trip, average trip miles, average trip duration in minutes, and
total tip revenue. For FHVHV, base fare revenue uses `base_passenger_fare` and
tip revenue uses `tips`; for Green and Yellow, the equivalent fields are
`fare_amount` and `tip_amount`.

#### Superset Dashboard

The development Compose stack includes Apache Superset at
`http://localhost:8089`. It connects to `datamart_db` and Trino over the shared
Compose network. The `Trino Query Engine` connection is available in SQL Lab;
select a catalog and schema to query Trino-backed data. Superset reads
`public.team_a_monitoring_dashboard`. Superset's own metadata is stored in a
separate PostgreSQL service and volume.

The provisioned **NYC Taxi Monthly Operations** dashboard includes trip,
revenue, weighted average fare, weighted average miles, weighted average
duration, and tip revenue KPI cards; monthly and taxi-type summaries; and top
pickup-zone charts. Use the dashboard's report-month and taxi-type filters.
Pickup zones are shown by location ID because the aggregate table does not
include zone names.

To start Superset, copy
`src/development/dashboard/.env.runtime.example` to
`src/development/dashboard/.env.runtime`, set strong values for the Superset
secret, admin password, and metadata database password, and use the same value
for `SUPERSET_METADATA_DB_PASSWORD` and `POSTGRES_PASSWORD`. Then run:

```bash
docker compose -f docker-compose.development.yaml up -d --build trino superset
```

To install Superset and its PostgreSQL and Trino connectors in a local Python
3.10+ environment instead, use the optional dependency group:

```bash
uv sync --extra dashboard
```

The local runtime environment file is ignored by Git. On this development
checkout it has already been generated. The dashboard, dataset, database
connection, and charts are provisioned idempotently when the Superset service
starts.


#### 🌿 Feature Store

📔 **Overview**

Feast (Feature Store) is an open-source feature store that serves as a centralized system for managing, storing, and serving machine learning features. In our platform, Feast acts as an abstraction layer between the ML engineering team and the underlying data infrastructure, providing:

- **Feature Discovery**: Browse and discover available features across all taxi data sources
- **Historical Features**: Retrieve point-in-time correct features for model training
- **Online Features**: Serve low-latency features for real-time model inference
- **Consistency**: Ensure training-serving consistency with unified feature definitions
- **Versioning**: Track and version feature definitions over time

In our architecture, Feast sits on top of the Gold Data Mart (PostgreSQL), abstracting away the complexity of SQL queries, table schemas, and data locations from ML engineers.

🛠️ **Configuration**

The Feast setup consists of the following components:

**Storage Infrastructure:**
- **Offline Store**: PostgreSQL (datamart) - Stores historical features for training datasets
- **Online Store**: Redis - Provides low-latency feature serving for real-time predictions
- **Registry**: SQL-based registry stored in PostgreSQL - Tracks feature definitions and metadata

**Feature Repository Structure** (`src/development/feature_store/feature_repo/`):

1. **`feature_store.yaml`**: Central configuration file defining:
     - Project name and provider settings
     - Offline store connection (PostgreSQL datamart)
     - Online store connection (Redis)
     - Registry configuration

2. **`entities.py`**: Defines entity keys for joining features:
     - `pickup_zone`: Primary entity using `pulocationid` as join key

3. **`data_sources.py`**: Defines data sources from PostgreSQL datamart:
     - `green_taxi_source`: Queries `green_taxi_mart` table
     - `yellow_taxi_source`: Queries `yellow_taxi_mart` table
     - `fhvhv_source`: Queries FHVHV mart table
     - Each source specifies timestamp field (`pickup_datetime`) for point-in-time joins

4. **`feature_views.py`**: Defines feature views and their schemas:
     - `green_taxi_features`: trip_miles, passenger_count, fare_amount
     - `yellow_taxi_features`: trip_miles, passenger_count, fare_amount
     - `fhvhv_features`: trip_miles, passenger_count, fare_amount
     - Each feature view has 365-day TTL (time-to-live)


🚀 **Setup and Deployment**

**1. Initialize Feast Repository:**
```bash
cd src/development/feature_store
feast apply
```
This command registers all feature definitions (entities, sources, and views) to the registry.

**2. Materialize Features to Online Store:**
```bash
# Materialize features for a specific time range
feast materialize-incremental $(date +%Y-%m-%d)
```
This copies features from the offline store (PostgreSQL) to the online store (Redis) for low-latency serving.

The taxi demand inference API is maintained separately in `src/development/ride_forcaster_app/`. It calls the Feast online feature server using the SDK and is deployed with `docker-compose.serving.yaml`.

## Section 4: Online Pipeline

### Data Sources

#### 📔 **Overview**

To enable real-time online feature computation, a data engineer must first ensure the source system also update data in real-time, e.g inserting records constantly into a database. Therefore, we host common databases widely used in industry to simulate this scenarios.

Moreover, the providers may already have their owned database, for example:

- PostgreSQL: Most common relational database, handle for different use cases.
- MongoDB: Common high-performance Document database.
- Cassandra: Write-heavy database.

In our system, I also use these databases for different data sources, specifically:

- PostgreSQL (`green_taxi_datasource`) for Green Taxi Source.
- Cassandra (`yellow_taxi_datasource`) for Yellow Taxi Source.
- MongoDB (`fhvhv_taxi_datasource`) for For-Hire-Vehicle (FHVHV) Source.

#### 🛠️ **Configuration**

The way I setup these database is listed in `docker-compose.source.yaml` . Specifically:

🐘 **PostgreSQL**

I use image `postgres:15` .

I also turn on Write Ahead Log (WAL) by setting `wal_level=logical` when starting PostgreSQL to enable capture data change (CDC) latter.

🌿 **MongoDB**: 

I use image `mongodb-community-server:7.0.30-ubi9` .

MongoDB change streams (used for CDC) require a replica set or sharded cluster. For local development, I run a single-node replica set.

The Compose service `fhvhv_taxi_datasource` starts MongoDB with replica set `rs0` and automatically initiates the single member `fhvhv_taxi_datasource:27017`. The settings live in `src/data_source/mongodb/mongod.conf`; no manual `mongosh` setup is needed. The named `mongodb_data` volume preserves the replica set configuration across container restarts. A compatibility network alias keeps existing replica set configurations that advertise `datasource3:27017` reachable.

This single-node replica set is intended for local CDC development. It provides a primary node for writes and reads, but does not provide the availability of a multi-node production replica set.

[Optional] Visualize Mongo database: To visualize Mongo database, please install MongoDB UI application such as MongoDB Compass. Since the replica set advertises the `fhvhv_taxi_datasource` hostname, map `127.0.0.1` to that name in `/etc/hosts` to connect from the host:

```jsx
127.0.0.1       fhvhv_taxi_datasource
```

After that, you can connect to MongoDB database:

![Figure: Visualization of MongoDB.](assets/section4/image2.png)

Figure 12: Visualization of MongoDB.

👁️ **Cassandra**:

Cassandra is a **write-heavy** database - thanks to its Log-structured merge-tree as its core data structure -  and also supports to distributed transaction pretty well. Therefore, Cassandra always in the top list of database when it comes to write-intensive app such as Log (traces), or in our cases. 

The source stack builds a custom image from `cassandra:4.0` with the Cassandra Debezium connector. Cassandra and the connector run as separate Compose services so their memory can be bounded independently.

To visualize Cassandra, one option is to use Trino. Start Trino with `docker-compose.development.yaml`, then access it through DBeaver to visualize Cassandra:

![Figure: Cassandra visualization through Trino.](assets/section4/image3.png)

Figure 13: Cassandra visualization through Trino.

*(\*) Note: To make Trino know the connection information to Cassandra, I create a config file at `src/development/trino/catalog/cassandra.properties` and mount it into `/etc/trino/catalog`.*

#### 🏭 Data Generator

In `docker-compose.source.yaml` , there are three additional services named `x_generator`  which is a service that constantly insert record into these database. You may find more information about these services at `./src/data_source/generator`.

### Debezium Connectors

#### 📔 Overview

Given that records have been updated constantly into some databases, we then capture these records using any platform that supports feature: Capture Data Change (CDC). One popular platform is Debezium, which I also use in our system.

During development, we found several challenges when enabling these features:

1. **Data content captured by Debezium is different between database**: Currently, Debezium provides CDC feature by reading the logs of a database. Since the info writes to the log in different database is different. For example, while Debezium can infer and parse captured data in PostgreSQL into write format, those for MongoDB is only a json string.
2. **The Debezium’s package supports for different database is mature in different levels**: I found that PostgreSQL is the most mature, where efficient compression technique like Arvo is support, it is not for MongoDB and Cassandra.
3. **The way to host Debezium’s engine to enable CDC is also different in databases**: While PostgreSQL and MongoDB run Debezium CDC plugins within Debezium engine service, Cassandra requires Debezium CDC engine to run as an independent java application.

In the section below, we would discuss how to setup Debezium CDC in details:

#### Configuration

🐘 **PostgreSQL &** 🌿 **MongoDB CDC**

Before running CDC for these two database, I host a Debezium service within in `docker-compose.stream.yaml` , service `debezium`. Basically, Debezium needs to connect to Kafka Message queue, so that it can insert message captured to a Kafka topic. This is set through an environment variable: `BOOTSTRAP_SERVERS`.

Moreover, I also configure Debezium to allow AvroConverter by:

1. Set `KEY_CONVERTER` and `VALUE_CONVERTER` to `io.confluent.connect.avro.AvroConverter`
2. Set Env variables to connect Debezium to Schema Registry.
3. Provide Debezium with required java packages at `./assets/jars/debezium_plugins`.

Since Debezium has already had built-in CDC packages for PostgreSQL and MongoDB, there is not need to install.

 After that, I submit PostgreSQL and MongoDB CDC configuration files through service `debezium-init` . You may find more information about these files at `src/online_pipeline/debezium`.

👁️ **Cassandra**:

Compared to PostgreSQL and MongoDB, CDC package for Cassandra needs to additionally install and run independently. For Cassandra 4.0, I found CDC package version `2.7.4.Final` is compatible with it. 

All configuration file is located at `src/data_source/cassandra` . Specially, several steps need to be done include:

1. Update Cassandra configuration file `cassandra.yaml` to enable cdc capture: `cdc_enabled: true`.
2. Configure Cassandra CDC app (e.g Kafka broker, Cassandra connection info, etc) with `config.properties` 

The `yellow_taxi_datasource` service runs Cassandra with a 512 MiB JVM heap and a 1 GiB container memory limit. The `cassandra_cdc` service runs the standalone CDC JVM with a 512 MiB heap and its own 1 GiB container limit. It shares Cassandra's network namespace to preserve the connector's loopback configuration. These are constrained development settings; increase them if the workload shows memory pressure or poor throughput.

#### 💻 Compression Method

In production, compression method such as Avro enable lower storage cost as well as leverage encoding/decoding speed compared to JSON. 

During development, I found that PostgreSQL can effortlessly enable these features. In PostgreSQL CDC config, I setup Avro Converter for captured data.

However, when it comes to MongoDB and Cassandra, it’s another story. I could summarize like this:

- Avro Formatter is supported, but outdated, and it hasn’t updated into new CDC package.
- CDC package has successfully encode data with Arvo, but does it encode correctly? And can consumer (in my case, Flink) able to parse the encoded data from the given schemas.

After several experiments, I decide not to use Avro for MongoDB and Cassandra, but JSON format for simplicity.

### Stream Computation

#### 📔 **Overview**

For stream computation, we use Flink - A distributed platform dedicated for stream computation. Compared to python service, Flink brings several advantages:

1. **Parallel computation**: Given a single complex task, Flink can plan (like Spark) and distribute tasks to multiple nodes to handle computation. In contrast, it is up to Python service to do all these work.
2. **Robust checkpointing mechanism**: Python service may relies Kafka Offsets mechanism to remember which messages have been read, which limited its computation capabilities (e.g aggregating multiple messages in Window). With its owned checkpoint mechanism, it is not the case for Flink.
3. **Support Window Aggregation**: Window Aggregation is a complex operation in event streaming platform. It should consider cases such as the delay of event, discriminate suitable events for this window, managing window state, etc.  

In our system, we implement the computation workflow for each data source illustrated in the figure below:

![Figure: Computation workflow of Flink.](assets/section4/image4.png)

Figure 14: Computation workflow of Flink.

1. **Parser**: For each data source within raw-x-topic, a parser that parse raw data extract from CDC into our desired format. For example, Avro parser for Green Taxi (PostgreSQL), String parser for Yellow Taxi (MongoDB), and Json parser for For-hire-vehicle (Cassandra). We also setup Watermark for data source to enable Window Aggregation operation.
2. Preprocessor: After parsing data into write format, we then preprocess each data source such as 1) Fill in missing values, 2) format data value (e.g index 1, 2 to meaningful string value), 2) Drop unused columns.
3. Join Source: Given each source, we join them together, construct a single unified table for all sources, prepare for online feature computation.
4. Online-feature processor: We compute online features that we have discussed in the DataSource section.
5. Finally, we insert online feature back into Kafka topic `online-feature-topic`.

The implementation details is listed at `src/online_pipeline/stream_engine` .

![Figure: Flink monitoring dashboard.](assets/section4/image6.png)

Figure 15: Flink Monitoring Dashboard.

#### 🏠 Flink cluster

![image.png](assets/section4/image5.png)
Figure 16: Flink cluster architecture.

I host a Flink cluster, specified at `docker-compose.stream.yaml` , service `flink-jobmanager` and `flink-taskmanager`  both shared image `flink:2.2.0-java21`. 

- Job Manager: Receive submitted Flink Job, manage state, checkpoint, planning, distributed tasks to Task Manager.
- Task Manager: Do the Flink’s task.

  

#### 🛠️ Built-in Flink Operation

In our Flink code, I use all built-in Flink function, from if-else condition, joining, data parsing, etc without any custom function to enable high-performance Flink computation. I believe these code’s files are a good reference for those who one to build Flink with Python since during our development, the reference code is somehow limited.

### Sink Connectors
Finally, given a online-feature computed by Flink, I configure Kafka Sink Connectors to insert records into online-feature table in PostgreSQL datamart. Kafka Sink Connectors would automatically create a table if it doesn’t exist. The configuration file is located at `src/online_pipeline/debezium/postgresql_sink.json`

```json
{
  "name": "online-feature-sink",
  "config": {
      "name": "online-feature-sink",
      "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
      "connection.url": "jdbc:postgresql://datamart_db:5432/datamart",
      "connection.user": "datamart_user",
      "connection.password": "datamart_password",
      "topics": "online-feature"
  }
}
```

## Section 5: Conclusion
In this project, we have designed and implemented a data pipeline that can handle both offline and online data processing for the NYC Taxi dataset. The system is designed to be scalable, maintainable, and efficient, leveraging modern technologies such as Apache Spark for batch processing and Apache Flink for stream processing.

## Reference
1. [NYC Taxi Dataset](https://www1.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
2. [Debezium](https://debezium.io/)
3. [Apache Flink](https://flink.apache.org/)
4. [Apache Spark](https://spark.apache.org/)
5. [Apache Airflow](https://airflow.apache.org/)
6. [Trino](https://trino.io/)
7. [Minio](https://min.io/)
8. [PostgreSQL](https://www.postgresql.org/)
