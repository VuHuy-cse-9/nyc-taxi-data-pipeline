# Taxi demand feature store

Feast serves the Flink aggregate table `public.online_feature` from the offline PostgreSQL datamart into a dedicated Redis online store. Features are keyed by pickup zone (`pulocationid`) and `taxi_type` (`green_taxi`, `yellow_taxi`, or `fore_hire_vehicle`). The FastAPI service exposes the current features and a short-horizon demand forecast.

## Start the stack

Start the offline Compose stack first so `datamart_db` and the shared `doan_nyc_network` are available. The root `.env` must define `DATAMART_DB`, `DATAMART_USER`, and `DATAMART_PASSWORD` (the offline stack uses PostgreSQL port 5434).

```bash
docker compose -f docker-compose.offline.yaml up -d datamart_db
docker compose -f docker-compose.feast.yaml up -d --build
```

`feast-init` waits for `public.online_feature`, applies the repository definitions, then bootstraps Redis from the preceding 365 days. `feast-materializer` refreshes the same range every 60 seconds so newly written Flink aggregates become available online. For a large production table, replace this full-range demo refresh with an incremental materialization strategy and a controlled backfill.

Redis is exposed on host port 6380, keeping the offline stack's Celery Redis service on port 6379 undisturbed. The API listens at `http://localhost:8999`.

## Forecast API

```bash
curl -X POST http://localhost:8999/forecast \
  -H 'content-type: application/json' \
  -d '{"pulocationid": 161, "taxi_type": "yellow_taxi", "horizon_minutes": 5}'
```

The response includes predicted rides, selected feature timestamp, and method. If no trained artifact exists yet, it uses an explicitly labeled fallback that extrapolates the recent 10-second demand rate. `GET /healthz` reports service health and whether a model artifact was loaded.

## Train a model

Install the feature-store extra with `uv sync --extra feast`, start both Compose stacks, then open `src/development/notebooks/taxi_demand_training.ipynb`. The notebook uses Feast historical retrieval for point-in-time features and future demand labels, evaluates a random forest on a chronological holdout, and writes `models/demand_forecaster.joblib`. Rebuild/restart the Feast API image after training to load the new model.

Feature definitions live in `feature_repo/`. When they change, run `feast apply` from that directory after setting the database and Redis environment variables. Do not commit trained model artifacts or generated Feast registries.
