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

Run commands from the repository root. The test dependency groups install only pytest and, for feature-store schema tests, Pydantic. Runtime service extras are intentionally omitted from CI unit tests:

| Service | Install dependencies | Run tests |
| --- | --- | --- |
| Data source | `uv sync --locked --no-default-groups --group test` | `uv run --no-sync pytest tests/data_source/` |
| Offline batch engine | `uv sync --locked --no-default-groups --group test` | `uv run --no-sync pytest tests/offline_pipeline/batch_engine/` |
| Offline orchestrator | `uv sync --locked --no-default-groups --group test` | `uv run --no-sync pytest tests/offline_pipeline/orchestrator/` |
| Online stream engine | `uv sync --locked --no-default-groups --group test` | `uv run --no-sync pytest tests/online_pipeline/stream_engine/` |
| Debezium | `uv sync --locked --no-default-groups --group test` | `uv run --no-sync pytest tests/online_pipeline/test_debezium_service.py` |
| Feature store | `uv sync --locked --no-default-groups --group test-feature-store` | `uv run --no-sync pytest tests/development/feature_store/` |
| Dashboard | `uv sync --locked --no-default-groups --group test` | `uv run --no-sync pytest tests/development/dashboard/` |
| Ride inference app | `uv sync --locked --no-default-groups --group test` | `uv run --no-sync pytest tests/development/ride_forcaster_app/` |

For additional pytest output, append options such as `-v` or `-q`, for example:

```bash
uv run --no-sync pytest -v tests/online_pipeline/stream_engine/
```

## Run All Tests

Install the shared test group plus the Pydantic test dependency, then run the test suite:

```bash
uv sync --locked --no-default-groups --group test-feature-store
uv run --no-sync pytest tests/
```

Runtime service extras remain separate and can conflict with each other. Install only the extra for the service you intend to run, in its own environment.

## Jenkins

Use a stage per service. Each pipeline installs the shared `test` group; feature-store also selects `test-feature-store` because its schema tests instantiate Pydantic models. The Cassandra pipeline currently runs the shared data-source structure tests because its service directory contains deployment configuration only. The batch and Spark pipelines share the lightweight batch path tests; all other Jenkinsfiles run their corresponding focused test module.
