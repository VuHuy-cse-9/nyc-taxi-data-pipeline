#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."

download() {
    local url=$1 destination=$2
    if [[ ! -s "$destination" ]]; then
        curl --fail --location --retry 3 --output "$destination.part" "$url"
        mv -- "$destination.part" "$destination"
    fi
}

case "${1:-}" in
    jars)
        central=https://repo.maven.apache.org/maven2
        confluent=https://packages.confluent.io/maven
        mkdir -p assets/jars/{connect_plugins,debezium_plugins}
        for artifact in \
            org/apache/flink/flink-connector-kafka/4.0.0-2.0/flink-connector-kafka-4.0.0-2.0.jar \
            org/apache/kafka/kafka-clients/3.9.0/kafka-clients-3.9.0.jar \
            org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar \
            org/apache/flink/flink-connector-jdbc/3.3.0-1.20/flink-connector-jdbc-3.3.0-1.20.jar \
            org/apache/flink/flink-avro/2.1.0/flink-avro-2.1.0.jar \
            org/apache/flink/flink-avro-confluent-registry/2.1.0/flink-avro-confluent-registry-2.1.0.jar \
            org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar \
            com/google/code/findbugs/jsr305/1.3.9/jsr305-1.3.9.jar \
            com/fasterxml/jackson/core/jackson-core/2.20.0/jackson-core-2.20.0.jar \
            com/fasterxml/jackson/core/jackson-databind/2.20.0/jackson-databind-2.20.0.jar \
            com/fasterxml/jackson/core/jackson-annotations/2.20/jackson-annotations-2.20.jar \
            com/fasterxml/jackson/datatype/jackson-datatype-jdk8/2.16.0/jackson-datatype-jdk8-2.16.0.jar; do
            download "$central/$artifact" "assets/jars/${artifact##*/}"
        done
        for artifact in \
            org/apache/avro/avro/1.11.4/avro-1.11.4.jar \
            com/google/guava/guava/32.0.1-jre/guava-32.0.1-jre.jar \
            com/google/guava/failureaccess/1.0.3/failureaccess-1.0.3.jar; do
            download "$central/$artifact" "assets/jars/debezium_plugins/${artifact##*/}"
        done
        download "$confluent/io/confluent/kafka-schema-registry-client/8.0.0/kafka-schema-registry-client-8.0.0.jar" \
            assets/jars/debezium_plugins/kafka-schema-registry-client-8.0.0.jar
        download "$confluent/io/confluent/kafka-connect-jdbc/10.8.2/kafka-connect-jdbc-10.8.2.jar" \
            assets/jars/connect_plugins/kafka-connect-jdbc-10.8.2.jar
        download "$central/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar" \
            assets/jars/connect_plugins/postgresql-42.7.7.jar
        ;;
    datasets)
        tlc=https://d37ci6vzurychx.cloudfront.net/trip-data
        mkdir -p datasets/{green_taxi,yellow_taxi,fhvhv}
        download "$tlc/green_tripdata_2025-11.parquet" datasets/green_taxi/green_tripdata_2025-11.parquet
        download "$tlc/yellow_tripdata_2025-11.parquet" datasets/yellow_taxi/yellow_tripdata_2025-11.parquet
        download "$tlc/fhv_tripdata_2025-11.parquet" datasets/fhvhv/fhv_tripdata_2025-11.parquet
        ;;
    *)
        printf 'Usage: %s {jars|datasets}\n' "$0" >&2
        exit 2
        ;;
esac
