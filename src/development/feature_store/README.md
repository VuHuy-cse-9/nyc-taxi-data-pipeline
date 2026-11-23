# Taxi demand feature store

Feast serves the Flink aggregate table `public.online_feature` from the offline PostgreSQL datamart into a dedicated Redis online store. Features are keyed by pickup zone (`pulocationid`) and `taxi_type` (`green_taxi`, `yellow_taxi`, or `fore_hire_vehicle`). This module contains the feature definitions and Feast server configuration.

## Start the stack

Start the offline Compose stack first so `datamart_db` and the shared `doan_nyc_network` are available. The root `.env` must define `DATAMART_DB`, `DATAMART_USER`, and `DATAMART_PASSWORD` (the offline stack uses PostgreSQL port 5434). The Feast Compose stack starts a separate PostgreSQL service for registry metadata, persists it in the `feast_registry_data` volume, and exposes it on host port 5435. Set `FEAST_REGISTRY_DB`, `FEAST_REGISTRY_USER`, and `FEAST_REGISTRY_PASSWORD` in `.env`; `FEAST_REGISTRY_ENDPOINT` and `FEAST_REGISTRY_PORT` default to `feast-registry-db` and `5432` for container access. The local datamart PostgreSQL server has SSL disabled, so set `DATAMART_SSLMODE=disable` in Airflow Variables and use the same value in the Feast environment. Use strong credentials outside local development.

```bash
docker compose -f docker-compose.offline.yaml up -d datamart_db
docker compose -f docker-compose.feast.yaml up -d --build
```

`feast-init` runs `feast apply` from the server repository to register definitions in PostgreSQL. The datamart and `public.online_feature` table must already exist and be reachable before starting this Compose stack. The `feast_materialization_dag` Airflow DAG runs every minute and calls `feast materialize-incremental` to load new rows from the datamart PostgreSQL database into Redis. Its first run backfills the feature view's TTL (currently 365 days); subsequent runs advance from Feast's recorded materialization position. Ensure the Airflow Docker worker can access `/var/run/docker.sock`, the `doan_nyc_network`, and the locally built `feast-feature-server:latest` image. Set Airflow Variables `DATAMART_ENDPOINT`, `DATAMART_PORT`, `DATAMART_DB`, `DATAMART_USER`, and `DATAMART_PASSWORD` for the offline source, plus `FEAST_REGISTRY_ENDPOINT`, `FEAST_REGISTRY_PORT`, `FEAST_REGISTRY_DB`, `FEAST_REGISTRY_USER`, and `FEAST_REGISTRY_PASSWORD` for registry access. The registry endpoint must resolve on the shared Docker network (normally `feast-registry-db:5432`).

Redis is exposed on host port 6380, keeping the offline stack's Celery Redis service on port 6379 undisturbed. The registry gRPC server, online HTTP feature server, and offline Arrow Flight server are exposed on ports 6570, 6566, and 8815 for local SDK clients. The ride forecasting API is maintained separately in `src/development/ride_forcaster_app/` and deployed with `docker-compose.serving.yaml`. These Compose ports are for local development; production deployments should place the services behind authenticated, TLS-enabled networking.

## Train a model

Install the Feast extra with `uv sync --extra feature-store`, start the offline and Feast stacks, export the remote client settings listed in the notebook introduction, then open `src/development/notebooks/taxi_demand_training.ipynb`. The notebook uses Feast historical retrieval for point-in-time features and labels through the remote offline service, evaluates a random forest on a chronological holdout, and writes the model to `src/development/ride_forcaster_app/models/demand_forecaster.joblib`. Rebuild/restart the serving stack after training to load the new model.

Feature definitions live once in `feature_repo/`. Its `feature_store.yaml` configures the server's direct registry and store connections; `feature_store.dev.yaml` configures SDK clients to use remote Feast services. Both files draw all values from environment variables. Run `feast apply` from `feature_repo/` using the server environment. The user config points to the remote Registry, Online Feature, and Offline Feature servers, so SDK clients do not need PostgreSQL or Redis credentials. The Feast online server exposes HTTP/JSON on port 6566; Feast's native offline server uses Arrow Flight/gRPC on port 8815 rather than FastAPI. The Registry Server uses gRPC on port 6570. Do not commit trained model artifacts or generated Feast registries.
