# Repository Guidelines

## Module Purpose and Layout

`src/offline_pipeline/orchestrator/` orchestrates monthly batch processing for Green, Yellow, and FHVHV taxi data. DAG definitions live in `dags/`; shared runtime configuration is in `config/airflow.cfg`. Each taxi DAG follows the same sequence: verify the source URL, ingest to MinIO, preprocess and validate data to MinIO, then run the dashboard aggregation after both validation and dashboard partition creation. Keep the three DAGs structurally consistent.

## Development Commands

From the repository root, build the batch image before running DAG tasks:

```bash
docker build -f src/offline_pipeline/batch_engine/Dockerfile -t doan-batch_processor:latest .
docker compose -f docker-compose.offline.yaml up -d
docker compose -f docker-compose.offline.yaml logs -f airflow-scheduler airflow-worker
```

The web UI is available at `http://localhost:8085`. Use `airflow dags list`, `airflow dags show green_taxi_dag`, or `airflow tasks test green_taxi_dag check_green_taxi_url 2025-01-01` inside an appropriate Airflow environment for focused validation.

## DAG Conventions and Contracts

Use four-space indentation, `snake_case` identifiers, and explicit task IDs ending in the taxi type and stage. Preserve the `@monthly` schedule, Airflow data-interval macros, and `catchup=True` unless the scheduling policy intentionally changes. DockerOperator tasks must use the `doan-batch_processor:latest` image, `doan_nyc_network`, and environment variables compatible with `src/offline_pipeline/batch_engine/configs/config.py`. Add new processing stages consistently to all taxi DAGs. The dashboard task must wait for both the validation task and dashboard partition setup.

## Validation and Changes

No automated DAG test suite is configured. Parse/import modified DAGs, run `airflow tasks test` for changed task definitions, and confirm task order in the UI or `airflow dags show`. For Docker changes, verify the batch image and network are available. Pull requests must state schedule, backfill, task-order, image, or environment-variable impacts and include relevant task logs or UI screenshots when helpful. Do not put credentials in DAG code or commit Airflow logs.
