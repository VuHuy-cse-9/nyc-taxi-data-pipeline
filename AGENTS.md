# Repository Guidelines

## Project Structure & Module Organization

This repository implements an NYC Taxi data platform organized by platform module.

- `src/offline_pipeline/` contains Airflow orchestration and the Spark batch engine.
- `src/online_pipeline/` contains the Debezium configuration and PyFlink stream engine.
- `src/development/` contains the Feast feature store and Trino/Superset configuration.
- `src/data_source/` contains source database configuration and data generators.
- `assets/jars/` holds runtime JARs; `assets/volumes/` holds persistent local service data; `datasets/` holds generator input data.
- Root `docker-compose.*.yaml` files group the service stacks. Documentation and architecture assets live in `README.md` and `assets/`.

## Build, Test, and Development Commands

Use Python 3.9+ and UV. Install only the stack you need because the optional dependency groups conflict:

```bash
uv sync --extra batch --extra orchestrator       # batch processing and Airflow dependencies
uv sync --extra stream       # PyFlink streaming dependencies
uv sync --extra feature-store       # Feast and feature-store dependencies
docker compose --project-directory . -f local/docker-compose.development.yaml up -d
docker compose --project-directory . -f local/docker-compose.offline.yaml up -d
docker compose --project-directory . -f local/docker-compose.stream.yaml up -d
```

Run batch modules from `src/offline_pipeline/batch_engine/`, for example `uv run -m ingest.ingest`. Submit the streaming job from `src/online_pipeline/stream_engine/` with `flink run -m localhost:8090 -py main.py --pyFiles deps.zip`. Apply Feast definitions from `src/development/feature_store/feature_repo/` using `feast apply`.

## Coding Style & Naming Conventions

Follow the existing Python style: four-space indentation, `snake_case` for files, functions, variables, and database fields; `PascalCase` for classes; and `UPPER_SNAKE_CASE` for constants. Keep taxi-specific implementations parallel across `yellow_taxi`, `green_taxi`, and `fhvhv`. Preserve schema field names and table/topic contracts when changing parsers or transformations. No formatter or linter is configured; format touched code consistently and keep imports readable.

## Testing Guidelines

There is no automated unit-test suite or coverage target currently. `tests/featurestore.ipynb` and `tests/materialize.ipynb` are integration notebooks. For changes, run the affected module against the relevant Compose stack and verify its output (Airflow task logs, Kafka/Flink job status, or Feast retrieval). Add focused `test_*.py` tests beside new testable logic when introducing it.

## Commit & Pull Request Guidelines

Recent history uses concise imperative subjects, often prefixed with `feat:`, `fix:`, or `docs:`. Keep commits scoped, e.g. `fix: handle null pickup location`. Pull requests should state the affected pipeline, configuration or schema changes, validation performed, and any required service setup. Include screenshots only for documentation or UI-visible changes; never commit credentials, generated datasets, or `assets/volumes/` data.
