# Debezium connector configuration

`run-all.sh` expands the local Compose connector templates before submitting them. The Kubernetes online feature sink uses Kafka Connect config provider references in `postgresql_sink_k8s.json`. The worker resolves those references from the Infisical-synced Secret. See the [Confluent setup guide](../../../helm/confluent/README.md).

The `debezium-init` service in `local/docker-compose.stream.yaml` passes these variables from the project `.env` file:

- `DATASOURCE1_DB`, `DATASOURCE1_USER`, and `DATASOURCE1_PASSWORD` for the green taxi PostgreSQL source.
- `DATAMART_ENDPOINT`, `DATAMART_PORT`, `DATAMART_DB`, `DATAMART_USER`, and `DATAMART_PASSWORD` for the PostgreSQL sink.
- `GREEN_TAXI_DATASOURCE_HOST` and `FHVHV_TAXI_DATASOURCE_HOST` for the source endpoints.

The green taxi CDC connector uses port 5432 inside the Compose network. `DATASOURCE1_PORT` is the host published port and is intentionally not used by the connector.

The Compose source database uses the same `DATASOURCE1_*` credentials as the CDC connector. Keep actual credentials in the ignored project `.env` file and do not commit it. If credentials were previously committed, rotate them in the source and datamart databases as well; removing them from current files does not erase Git history.

## Source connector startup and recovery

The source databases run in Docker Compose, while the PostgreSQL and MongoDB Debezium connectors run in the Kubernetes Connect worker in the `message-queue-ns` namespace. The Compose service `debezium_source_connectors` only submits connector configurations through the `debezium-connect.localhost` ingress; it exits after submission. An exit status of `0` from that one-shot service does not mean the connector tasks connected successfully.

The Compose startup dependencies wait for the PostgreSQL health check and MongoDB replica-set initialization. They do not verify that the published source ports are reachable from the Kubernetes Connect pod. In the observed failure, both connector tasks were `FAILED` with `Connection refused` to the configured host (`K8S_SOURCE_DB_HOST`) on PostgreSQL port `10001` and MongoDB port `27017`. The connector resources still reported `RUNNING`, so check task states as well as connector states. Once the source containers were healthy and those host ports were reachable from the cluster, restarting the failed tasks restored both to `RUNNING` and records appeared in Kafka.

To diagnose this path:

1. Check `docker compose --project-directory . -f local/docker-compose.source.yaml ps` and confirm `green_taxi_datasource` and `fhvhv_taxi_datasource` are healthy.
2. Check both connector task states through the Debezium ingress:

   ```bash
   curl -sS -H 'Host: debezium-connect.localhost' \
     http://localhost:8080/connectors/source-postgres-green-taxi/status
   curl -sS -H 'Host: debezium-connect.localhost' \
     http://localhost:8080/connectors/source-mongodb-fhvhv-taxi/status
   ```

3. If a task is `FAILED` with a connection error, verify `K8S_SOURCE_DB_HOST` is reachable from Kubernetes on ports `10001` and `27017`. After fixing the address or waiting for the source databases to become available, restart only failed tasks:

   ```bash
   curl -sS -X POST -H 'Host: debezium-connect.localhost' \
     'http://localhost:8080/connectors/source-postgres-green-taxi/restart?includeTasks=true&onlyFailed=true'
   curl -sS -X POST -H 'Host: debezium-connect.localhost' \
     'http://localhost:8080/connectors/source-mongodb-fhvhv-taxi/restart?includeTasks=true&onlyFailed=true'
   ```

4. Confirm the tasks return to `RUNNING`, then inspect the raw topics: `raw.public.green_taxi`, `raw.datasource3.fhvhv_taxi`, and `raw.default.yellow_taxi`. The first two are produced by these Kubernetes Debezium connectors; the yellow taxi topic is produced by the Cassandra CDC container.
