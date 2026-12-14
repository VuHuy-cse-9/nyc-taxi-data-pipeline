import os

from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col

from jar_paths import JARS_PATH


def execute_sql(table_env: TableEnvironment, statement: str):
    """Apply runtime endpoints to the repository's Kafka and registry DDL."""
    statement = statement.replace(
        "broker:29092",
        os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker:29092"),
    ).replace(
        "schema-registry:8081",
        os.getenv("SCHEMA_REGISTRY_HOST_PORT", "schema-registry:8081"),
    )
    return table_env.execute_sql(statement)


def create_table_environment() -> TableEnvironment:
    """Create a streaming TableEnvironment with the connectors used by the jobs."""
    table_env = TableEnvironment.create(
        environment_settings=EnvironmentSettings.in_streaming_mode()
    )
    table_env.get_config().set("table.local-time-zone", "America/New_York")
    table_env.get_config().set("parallelism.default", "1")
    table_env.get_config().set("taskmanager.memory.network.max", "1gb")
    table_env.get_config().set("taskmanager.memory.network.fraction", "0.5")
    jar_names = (
        "flink-connector-kafka-4.0.0-2.0.jar",
        "kafka-clients-3.9.0.jar",
        "postgresql-42.7.7.jar",
        "flink-connector-jdbc-3.3.0-1.20.jar",
        "flink-avro-2.1.0.jar",
        "debezium_plugins/avro-1.11.4.jar",
        "jackson-databind-2.20.0.jar",
        "jackson-core-2.20.0.jar",
        "jackson-annotations-2.20.jar",
        "jsr305-1.3.9.jar",
        "flink-avro-confluent-registry-2.1.0.jar",
        "debezium_plugins/kafka-schema-registry-client-8.0.0.jar",
        "debezium_plugins/guava-32.0.1-jre.jar",
        "jackson-datatype-jdk8-2.16.0.jar",
        "debezium_plugins/failureaccess-1.0.3.jar",
    )
    table_env.get_config().set(
        "pipeline.jars",
        ";".join(f"file://{JARS_PATH}/{jar_name}" for jar_name in jar_names),
    )
    return table_env


def insert_table(table_env: TableEnvironment, table, sink_name: str) -> None:
    result = table.execute_insert(sink_name)
    if os.getenv("FLINK_JOB_WAIT_FOR_COMPLETION", "false").lower() in {
        "1", "true", "yes"
    }:
        result.wait()


def select_sink_columns(
    table, column_names, integer_columns=(), string_columns=()
):
    """Project into sink order and normalize JSON sink primitive types."""
    expressions = []
    for name in column_names:
        expression = col(name)
        if name in integer_columns:
            expression = expression.cast(DataTypes.INT())
        elif name in string_columns:
            expression = expression.cast(DataTypes.STRING())
        expressions.append(expression.alias(name))
    return table.select(*expressions)
