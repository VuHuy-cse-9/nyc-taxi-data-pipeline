# NYC Data Processing Pipeline

![](./assets/mlops2_architecture.png)

# Install dependency
uv sync --extra batch --extra orchestrator
uv sync --extra stream

# Streaming pipeline
## Start the source databases and data generators
docker compose --project-directory . -f local/docker-compose.source.yaml up -d

## Start the online pipeline services
docker compose --project-directory . -f local/docker-compose.stream.yaml up -d
cd src/online_pipeline/stream_engine && python3 main.py

## Note on MongoDB setup
MongoDB replica set `rs0` is configured and initiated automatically when the source Compose stack starts. No manual `mongosh` setup is required. The member is advertised as `fhvhv_taxi_datasource:27017` for other containers. In `/etc/hosts`, add the following line to connect from the host (for example, MongoDB Compass):
```
127.0.0.1 fhvhv_taxi_datasource
```


## 3. Note
Trino and its services are used to query and visualize cassandra database.
Use mongoDB Compass to visualize mongodb database.
Use DBeaver to visualize postgresql database.
