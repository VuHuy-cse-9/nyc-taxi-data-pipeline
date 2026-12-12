# Repository Guidelines

## Module Purpose and Layout

`src/development/feature_store/` owns the Feast feature repo and Feast server image. The ride inference FastAPI application lives in `src/development/ride_forcaster_app/`. Keep feature definitions in the single `feature_repo/`. Its `feature_store.yaml` configures server-side direct store connections and `feature_store.dev.yaml` configures SDK clients to use remote Feast services. Keep all config values environment-backed and update both files when their contracts change.

## Development Commands

Install dependencies from the repository root with `uv sync --extra feature-store`. Start the Feast services with:

```bash
docker compose --project-directory . -f local/docker-compose.feast.yaml up -d --build
```

From `src/development/feature_store/feature_repo/`, run `feast apply` after changing definitions. Materialization is scheduled by the Airflow Feast DAG. The Feast online, offline, and registry services use ports 6566, 8815, and 6570. Run the ride inference API from `src/development/ride_forcaster_app/` using `local/docker-compose.serving.yaml`.

## API and Feature Conventions

Use four-space Python indentation, `snake_case` identifiers, and keep Feast entity, feature-view, feature, and timestamp names stable as public contracts. Keep offline-store schemas compatible with the PostgreSQL datamart and use Redis only through the configured Feast online store. Read credentials and store endpoints from environment variables; never embed them in Python or YAML.

## Validation and Changes

No automated test suite is configured. After a definition change, run `feast apply`, materialize a safe date range, and verify retrieval through the online feature server. For inference API changes, work in `src/development/ride_forcaster_app/`. In pull requests, describe feature-contract, registry, Redis, or PostgreSQL prerequisites and do not commit generated registry/database artifacts or secrets.
