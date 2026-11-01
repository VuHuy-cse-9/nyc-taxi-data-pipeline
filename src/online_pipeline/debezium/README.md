# Debezium connector configuration

Connector JSON files are templates. `run-all.sh` expands them from the environment before submitting them to Kafka Connect, so credentials are not stored in the connector files.

The `debezium-init` service in `docker-compose.stream.yaml` passes these variables from the project `.env` file:

- `DATASOURCE1_DB`, `DATASOURCE1_USER`, and `DATASOURCE1_PASSWORD` for the green taxi PostgreSQL source.
- `DATAMART_ENDPOINT`, `DATAMART_PORT`, `DATAMART_DB`, `DATAMART_USER`, and `DATAMART_PASSWORD` for the PostgreSQL sink.
- `GREEN_TAXI_DATASOURCE_HOST` and `FHVHV_TAXI_DATASOURCE_HOST` for the source endpoints.

The green taxi CDC connector uses port 5432 inside the Compose network. `DATASOURCE1_PORT` is the host published port and is intentionally not used by the connector.

The Compose source database uses the same `DATASOURCE1_*` credentials as the CDC connector. Keep actual credentials in the ignored project `.env` file and do not commit it. If credentials were previously committed, rotate them in the source and datamart databases as well; removing them from current files does not erase Git history.
