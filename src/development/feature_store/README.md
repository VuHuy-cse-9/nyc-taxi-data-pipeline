# Taxi demand feature store

Feast reads the Flink aggregate table `datamart.public.online_feature` through Trino and materializes the features into a dedicated Redis online store. The Trino `datamart` catalog connects to the PostgreSQL datamart; the Feast offline store is Trino. Features are keyed by pickup zone (`pulocationid`) and `taxi_type` (`green_taxi`, `yellow_taxi`, or `fore_hire_vehicle`).

## Start the stack

Start the offline stack and Trino first. Trino must expose its PostgreSQL-backed `datamart` catalog and the shared `doan_nyc_network` must be available. Feast also uses the `silver` Hive catalog to upload temporary entity dataframes for historical retrieval, so the configured dataset schema (default `default`) must exist and permit creating tables. The root `.env` must define `DATAMART_DB`, `DATAMART_USER`, and `DATAMART_PASSWORD` for Trino's catalog. The Feast Compose stack starts a separate PostgreSQL service for registry metadata, persists it in the `feast_registry_data` volume, and exposes it on host port 5435. Set `FEAST_REGISTRY_DB`, `FEAST_REGISTRY_USER`, and `FEAST_REGISTRY_PASSWORD` in `.env`; `FEAST_REGISTRY_ENDPOINT` and `FEAST_REGISTRY_PORT` default to `feast-registry-db` and `5432` for container access. Trino connection settings default to `FEAST_TRINO_HOST=trino`, `FEAST_TRINO_PORT=8080`, `FEAST_TRINO_CATALOG=silver`, `FEAST_TRINO_USER=feast`, and `FEAST_TRINO_DATASET=default`.

```bash
docker compose -f docker-compose.offline.yaml up -d datamart_db
docker compose -f docker-compose.development.yaml up -d trino
docker compose -f docker-compose.feast.yaml up -d --build
```

`feast-init` runs `feast apply` from the server repository to register definitions in PostgreSQL. Trino and `datamart.public.online_feature` must already be reachable before starting this Compose stack. The `feast_materialization_dag` Airflow DAG runs hourly and calls `feast materialize-incremental` to load new rows through Trino into Redis. Its first run backfills the feature view's TTL (currently 365 days); subsequent runs advance from Feast's recorded materialization position. Ensure the Airflow Docker worker can access `/var/run/docker.sock`, the `doan_nyc_network`, and the locally built `feast-feature-server:latest` image. Set Airflow Variables `FEAST_TRINO_HOST`, `FEAST_TRINO_PORT`, `FEAST_REGISTRY_ENDPOINT`, `FEAST_REGISTRY_PORT`, `FEAST_REGISTRY_DB`, `FEAST_REGISTRY_USER`, and `FEAST_REGISTRY_PASSWORD`. For the local Compose network, use `trino` and `8080` for the Trino host and port. The registry endpoint must resolve on the shared Docker network (normally `feast-registry-db:5432`).

Redis is exposed on host port 6380, keeping the offline stack's Celery Redis service on port 6379 undisturbed. The registry gRPC server, online HTTP feature server, and offline Arrow Flight server are exposed on ports 6570, 6566, and 8815 for local SDK clients. The ride forecasting API is maintained separately in `src/development/ride_forcaster_app/` and deployed with `docker-compose.serving.yaml`. These Compose ports are for local development; production deployments should place the services behind authenticated, TLS-enabled networking.

## Train a model

Install the Feast extra with `uv sync --extra feature-store`, start the offline, Trino, and Feast stacks, export the remote client settings listed in the notebook introduction, then open `src/development/notebooks/taxi_demand_training.ipynb`. The notebook uses Feast historical retrieval through the Offline API on port `8815`; the server executes point-in-time queries through Trino. The SDK client uses the shared feature repository's remote config and needs no PostgreSQL or Trino credentials. The notebook evaluates a random forest on a chronological holdout and writes the model to `src/development/ride_forcaster_app/models/demand_forecaster.joblib`. Rebuild/restart the serving stack after training to load the new model.

Feature definitions live once in `feature_repo/`. Its `feature_store.yaml` configures the server's direct registry, Trino offline store, and online store; `feature_store.dev.yaml` configures SDK clients to use remote Feast services. The server config reads its Trino endpoint and catalog from environment variables. Run `feast apply` from `feature_repo/` using the server environment. The Feast online server exposes HTTP/JSON on port 6566; Feast's native offline server uses Arrow Flight/gRPC on port 8815 rather than FastAPI. The Registry Server uses gRPC on port 6570. Do not commit trained model artifacts or generated Feast registries.
