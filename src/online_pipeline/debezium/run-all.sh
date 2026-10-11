#!/usr/bin/env bash
set -e

postgres_config=$(mktemp)
mongo_config=$(mktemp)
trap 'rm -f "$postgres_config" "$mongo_config"' EXIT

envsubst '${GREEN_TAXI_DATASOURCE_HOST}' < /app/datasource1-cdc-avro.json > "$postgres_config"
envsubst '${FHVHV_TAXI_DATASOURCE_HOST}' < /app/datasource3-mongo.json > "$mongo_config"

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
    /app/run-kafka-connect.sh update_connector online-feature-sink /app/postgresql_sink.json
else
    /app/run-kafka-connect.sh register_connector /app/postgresql_sink.json
fi

echo "✅ All connectors registered successfully"
