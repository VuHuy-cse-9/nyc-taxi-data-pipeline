# Repository Guidelines

## Module Purpose and Layout

`src/offline_pipeline/orchestrator/` orchestrates monthly batch processing for Green, Yellow, and FHVHV taxi data. DAG definitions live in `dags/`; shared runtime configuration is in `config/airflow.cfg`. Each taxi source DAG verifies the source URL, ingests to MinIO, preprocesses to Parquet, and validates to silver Parquet. `team_a_dashboard_dag` waits for the matching monthly validation task in all three source DAGs, then aggregates the three silver datasets and writes dashboard metrics to PostgreSQL.
`feast_materialization_dag` incrementally copies Feast features from the datamart PostgreSQL store to Redis hourly. Its Kubernetes variant runs a Harbor image pod and is loaded by the Airflow Helm deployment.

## Development Commands

From the repository root, build the batch image before running DAG tasks:

```bash
docker build -f src/offline_pipeline/batch_engine/Dockerfile -t doan-batch_processor:latest .
docker compose --project-directory . -f local/docker-compose.offline.yaml up -d
docker compose --project-directory . -f local/docker-compose.spark.yaml up -d
docker compose --project-directory . -f local/docker-compose.offline.yaml logs -f airflow-scheduler airflow-worker
```

The web UI is available at `http://localhost:8085`. Use `airflow dags list`, `airflow dags show green_taxi_dag`, or `airflow tasks test green_taxi_dag check_green_taxi_url 2025-01-01` inside an appropriate Airflow environment for focused validation.

## DAG Conventions and Contracts

Use four-space indentation, `snake_case` identifiers, and explicit task IDs ending in the taxi type and stage. Preserve the `@monthly` schedule, matching data intervals across source and dashboard DAGs, and `catchup=True` unless the scheduling policy intentionally changes. Compose DAGs use DockerOperator with the local batch image and `doan_nyc_network`; Kubernetes DAGs live under `dags/kubernetes/`, use KubernetesPodOperator with the versioned Harbor image, and are loaded separately by the Airflow Helm deployment. Keep source stages consistent across both variants. The dashboard DAG must use one `ExternalTaskSensor` for each validation task and wait for all three sensors plus dashboard partition setup before aggregation.

The dashboard sensors currently normalize the dashboard logical date to midnight and look for the source task at that exact logical date. Scheduled monthly runs use midnight; manual runs at another time on the same calendar date will not match. The sensor does not filter by `scheduled__` or `manual__` run ID and does not search for the latest successful run that day. Defer that behavior until a custom sensor can query the authenticated Airflow public API; Airflow 3 task code must not query the metadata database ORM directly.

Keep Feast materialization incremental and set `max_active_runs=1` so concurrent runs cannot race while advancing Feast's materialization position. The Kubernetes materialization task uses Trino and the `feature-serving-ns` Redis service. It builds the PostgreSQL registry URL at startup from the Infisical-synced `airflow-datamart-credentials` Secret in the `orchestrator-ns` namespace.

## Validation and Changes

No automated DAG test suite is configured. Parse/import modified DAGs, run `airflow tasks test` for changed task definitions, and confirm task order in the UI or `airflow dags show`. For Docker changes, verify the batch image and network are available. Pull requests must state schedule, backfill, task-order, image, or environment-variable impacts and include relevant task logs or UI screenshots when helpful. Do not put credentials in DAG code or commit Airflow logs.
