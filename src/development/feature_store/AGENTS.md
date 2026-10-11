# Repository Guidelines

## Module Purpose and Layout

`src/development/feature_store/` exposes curated taxi features through Feast and a FastAPI service. `app.py` owns the HTTP API; `schemas.py` defines request and response models; `configs/` creates application settings and the Feast client. Keep Feast definitions in `feature_repo/`: `entities.py`, `data_sources.py`, and `feature_views.py` define the contract, while `feature_store.yaml` configures the registry, PostgreSQL offline store, and Redis online store.

## Development Commands

Install dependencies from the repository root with `uv sync --extra feast`. Start Redis and the API with:

```bash
docker compose -f docker-compose.feast.yaml up -d --build
```

From `src/development/feature_store/feature_repo/`, run `feast apply` after changing definitions and `feast materialize-incremental YYYY-MM-DD` to populate the online store. The API container serves `feature_store.app:app` on port 8000 (mapped to host port 8999 by Compose).

## API and Feature Conventions

Use four-space Python indentation, `snake_case` identifiers, Pydantic models for external payloads, and explicit types for API responses. Treat Feast entity names, feature-view names, feature names, and event timestamps as public contracts: update the FastAPI feature list and response mapping when any of them changes. Keep offline-store schemas compatible with the PostgreSQL datamart and use Redis only through the configured Feast online store. Read credentials and store endpoints from environment variables; never embed them in Python or YAML.

## Validation and Changes

No automated test suite is configured. After a definition change, run `feast apply`, materialize a safe date range, and verify online retrieval through `POST /get-features` with valid `pulocationid` and `event_timestamp` data. For API changes, validate request errors and response field types. Add focused `test_*.py` tests for schema and endpoint logic when practical. In pull requests, describe any feature-contract, registry, Redis, or PostgreSQL prerequisite and do not commit generated registry/database artifacts or secrets.
