#!/usr/bin/env bash
set -e

: "${GREEN_TAXI_DATASOURCE_HOST:?Set GREEN_TAXI_DATASOURCE_HOST}"
: "${GREEN_TAXI_DATASOURCE_PORT:?Set GREEN_TAXI_DATASOURCE_PORT}"
: "${FHVHV_TAXI_DATASOURCE_HOST:?Set FHVHV_TAXI_DATASOURCE_HOST}"
: "${DATASOURCE1_DB:?Set DATASOURCE1_DB}"
: "${DATASOURCE1_USER:?Set DATASOURCE1_USER}"
: "${DATASOURCE1_PASSWORD:?Set DATASOURCE1_PASSWORD}"
: "${DATAMART_ENDPOINT:?Set DATAMART_ENDPOINT}"
: "${DATAMART_PORT:?Set DATAMART_PORT}"
: "${DATAMART_DB:?Set DATAMART_DB}"
: "${DATAMART_USER:?Set DATAMART_USER}"
: "${DATAMART_PASSWORD:?Set DATAMART_PASSWORD}"

postgres_config=$(mktemp)
mongo_config=$(mktemp)
sink_config=$(mktemp)
trap 'rm -f "$postgres_config" "$mongo_config" "$sink_config"' EXIT

python3 /app/render_config.py /app/datasource1-cdc-avro.json > "$postgres_config"
python3 /app/render_config.py /app/datasource3-mongo.json > "$mongo_config"
python3 /app/render_config.py /app/postgresql_sink.json > "$sink_config"

echo "➡️ Register Debezium connector 1"
if curl --fail --silent http://debezium:8083/connectors/datasource1-avro >/dev/null; then
    /app/run.sh update_connector datasource1-avro "$postgres_config"
else
    /app/run.sh register_connector "$postgres_config"
fi

echo "➡️ Register Debezium connector 2"
if curl --fail --silent http://debezium:8083/connectors/datasource3-mongo >/dev/null; then
    /app/run.sh update_connector datasource3-mongo "$mongo_config"
else
    /app/run.sh register_connector "$mongo_config"
fi

echo "➡️ Register Sink connector"
if curl --fail --silent http://connect:8083/connectors/online-feature-sink >/dev/null; then
    /app/run-kafka-connect.sh update_connector online-feature-sink "$sink_config"
else
    /app/run-kafka-connect.sh register_connector "$sink_config"
fi

echo "✅ All connectors registered successfully"
