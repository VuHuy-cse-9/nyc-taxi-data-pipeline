# Repository Guidelines

## Project Structure & Module Organization

This repository implements an NYC Taxi platform with batch and streaming paths.

- `batch_processing/` contains ingestion, Spark warehouse transformations, datamart loaders, shared configuration, and SQL schemas.
- `airflow/dags/` defines the monthly Yellow, Green, and FHVHV batch workflows.
- `stream_processing/` contains PyFlink parsing, preprocessing, schemas, and online-feature aggregation.
- `feature_store/` provides the Feast repository and FastAPI service; use `feature_store/feature_repo/` for entities, sources, and feature views.
- `local/` holds Docker service configuration and source-data generators. `docker-compose.*.yaml` files group the local stacks. Documentation and architecture assets live in `README.md`, `docs/`, and `assets/`.

## Build, Test, and Development Commands

Use Python 3.9+ and UV. Install only the stack you need because the optional dependency groups conflict:

```bash
uv sync --extra spark       # batch processing and Airflow dependencies
uv sync --extra flink       # PyFlink streaming dependencies
uv sync --extra feast       # Feast and feature-store dependencies
docker compose -f docker-compose.development.yaml up -d
docker compose -f docker-compose.offline.yaml up -d
docker compose -f docker-compose.stream.yaml up -d
```

Run batch modules from `batch_processing/`, for example `uv run -m ingest.ingest`. Submit the streaming job from `stream_processing/` with `flink run -m localhost:8090 -py main.py --pyFiles deps.zip`. Apply Feast definitions from `feature_store/feature_repo/` using `feast apply`.

## Coding Style & Naming Conventions

Follow the existing Python style: four-space indentation, `snake_case` for files, functions, variables, and database fields; `PascalCase` for classes; and `UPPER_SNAKE_CASE` for constants. Keep taxi-specific implementations parallel across `yellow_taxi`, `green_taxi`, and `fhvhv`. Preserve schema field names and table/topic contracts when changing parsers or transformations. No formatter or linter is configured; format touched code consistently and keep imports readable.

## Testing Guidelines

There is no automated unit-test suite or coverage target currently. `tests/featurestore.ipynb` and `tests/materialize.ipynb` are integration notebooks. For changes, run the affected module against the relevant Compose stack and verify its output (Airflow task logs, Kafka/Flink job status, or Feast retrieval). Add focused `test_*.py` tests beside new testable logic when introducing it.

## Commit & Pull Request Guidelines

Recent history uses concise imperative subjects, often prefixed with `feat:`, `fix:`, or `docs:`. Keep commits scoped, e.g. `fix: handle null pickup location`. Pull requests should state the affected pipeline, configuration or schema changes, validation performed, and any required service setup. Include screenshots only for documentation or UI-visible changes; never commit credentials, generated datasets, or `local/volumes/` data.
