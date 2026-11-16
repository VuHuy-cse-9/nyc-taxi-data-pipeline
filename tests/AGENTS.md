# Pytest Guide

## Test Layout

Tests are grouped to match the services under `src/`. Each service can be run independently, which lets Jenkins use a focused stage for the module it builds.

```text
tests/
├── data_source/
├── offline_pipeline/
│   ├── batch_engine/
│   └── orchestrator/
├── online_pipeline/
│   └── stream_engine/
└── development/
    ├── dashboard/
    ├── feature_store/
    └── ride_forcaster_app/
```

Shared pytest configuration is in the repository-root `pytest.ini` and `tests/conftest.py`. Test files use the `test_*.py` naming pattern. Add unit tests for service logic in that service's directory; keep tests independent of external services where possible, and mock network, database, Kafka, Spark, Flink, and Feast boundaries when testing pure logic.

## Install and Run One Service

Run commands from the repository root. Install the service extra together with the shared pytest extra, then pass that service's test directory to pytest:

| Service | Install dependencies | Run tests |
| --- | --- | --- |
| Data source | `uv sync --extra test --extra datasource` | `uv run pytest tests/data_source/` |
| Offline batch engine | `uv sync --extra test --extra batch` | `uv run pytest tests/offline_pipeline/batch_engine/` |
| Offline orchestrator | `uv sync --extra test --extra orchestrator` | `uv run pytest tests/offline_pipeline/orchestrator/` |
| Online stream engine | `uv sync --extra test --extra stream` | `uv run pytest tests/online_pipeline/stream_engine/` |
| Debezium | `uv sync --extra test` | `uv run pytest tests/online_pipeline/test_debezium_service.py` |
| Feature store | `uv sync --extra test --extra feature-store` | `uv run pytest tests/development/feature_store/` |
| Dashboard | `uv sync --extra test --extra dashboard` | `uv run pytest tests/development/dashboard/` |
| Ride inference app | `uv sync --extra test --extra inference` | `uv run pytest tests/development/ride_forcaster_app/` |

For additional pytest output, append options such as `-v` or `-q`, for example:

```bash
uv run pytest -v tests/online_pipeline/stream_engine/
```

## Run All Tests

Install all service extras needed by the checkout, then run the default test set:

```bash
uv run pytest
```

Some service extras have dependency conflicts declared in the root `pyproject.toml`. Install and run those services in separate virtual environments or Jenkins stages rather than resolving all extras in one environment.

## Jenkins

Use a stage per service. Install `test` plus that service's extra (where applicable), then invoke pytest on that Jenkinsfile's matching test module from the repository root. The Cassandra pipeline currently has no Python entrypoint tests because its service directory contains deployment configuration only. The batch and Spark pipelines can share batch-engine test coverage; all other Jenkinsfiles have a specific test module.
