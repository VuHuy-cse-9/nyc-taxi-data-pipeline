# Ride forecaster API

This FastAPI application retrieves online features through Feast's SDK and the client configuration in the shared feature repo, then returns a short-horizon ride demand forecast.

Start the offline and Feast stacks before starting the serving stack:

```bash
docker compose --project-directory . -f local/docker-compose.offline.yaml up -d datamart_db
docker compose --project-directory . -f local/docker-compose.feast.yaml up -d --build
docker compose --project-directory . -f local/docker-compose.serving.yaml up -d --build
```

The API is available at `http://localhost:8999`. For example:

```bash
curl -X POST http://localhost:8999/forecast \
  -H 'content-type: application/json' \
  -d '{"pulocationid": 161, "taxi_type": "yellow_taxi", "horizon_minutes": 5}'
```

`GET /healthz` reports API health and whether a trained model artifact is loaded. When no model exists, the API uses a recent-demand fallback.
