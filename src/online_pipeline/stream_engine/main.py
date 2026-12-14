from pyflink.table import Table
from pyflink.table.expressions import TimePointUnit, col
import pyflink.table.expressions as F
from pyflink.table import DataTypes

from jobs.clean_topics import FHVHV_SOURCE, GREEN_SOURCE, YELLOW_SOURCE
from jobs.common import create_table_environment, execute_sql, insert_table
from online_feat import compute_online_feature
from schemas import SINK_PAYLOAD_TYPE, SINK_SCHEMA_TYPE


ONLINE_FEATURE_SINK = """
CREATE TABLE online_feature (
    id STRING NOT NULL,
    schema ROW(
        type STRING,
        fields ARRAY<ROW(field STRING, type STRING, optional BOOLEAN, name STRING, version INT)>
    ),
    payload ROW(
        pulocationid INT,
        window_start BIGINT NOT NULL,
        window_end BIGINT NOT NULL,
        demand_per_zone BIGINT NOT NULL,
        taxi_type STRING,
        fleet_composition_per_zone BIGINT NOT NULL,
        netflow_in INT NOT NULL,
        netflow_out INT NOT NULL,
        trip_avg_speed_mph DOUBLE,
        trip_min_speed_mph DOUBLE,
        trip_max_speed_mph DOUBLE,
        trip_stddev_speed_mph DOUBLE,
        trip_percentile_25_speed_mph DOUBLE,
        trip_percentile_75_speed_mph DOUBLE,
        trip_median_speed_mph DOUBLE
    ),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'online-feature',
    'properties.bootstrap.servers' = 'broker:29092',
    'key.format' = 'json',
    'value.format' = 'json',
    'value.fields-include' = 'EXCEPT_KEY'
)
"""


def create_sink_table(table: Table):
    def to_unix_timestamp(timestamp_column):
        epoch = F.lit("1970-01-01 00:00:00").to_timestamp
        return F.timestamp_diff(
            TimePointUnit.SECOND, epoch, timestamp_column
        ).cast(DataTypes.BIGINT()) * F.lit(1000)

    schema_fields = [
        ("pulocationid", "int32", False, "org.apache.kafka.connect.data.Int32"),
        ("window_start", "int64", False, "org.apache.kafka.connect.data.Timestamp"),
        ("window_end", "int64", False, "org.apache.kafka.connect.data.Timestamp"),
        ("demand_per_zone", "int64", False, "org.apache.kafka.connect.data.Int64"),
        ("taxi_type", "string", False, "org.apache.kafka.connect.data.String"),
        ("fleet_composition_per_zone", "int64", False, "org.apache.kafka.connect.data.Int64"),
        ("netflow_in", "int32", False, "org.apache.kafka.connect.data.Int32"),
        ("netflow_out", "int32", False, "org.apache.kafka.connect.data.Int32"),
        ("trip_avg_speed_mph", "double", True, "org.apache.kafka.connect.data.Float64"),
        ("trip_min_speed_mph", "double", True, "org.apache.kafka.connect.data.Float64"),
        ("trip_max_speed_mph", "double", True, "org.apache.kafka.connect.data.Float64"),
        ("trip_stddev_speed_mph", "double", True, "org.apache.kafka.connect.data.Float64"),
        ("trip_percentile_25_speed_mph", "double", True, "org.apache.kafka.connect.data.Float64"),
        ("trip_percentile_75_speed_mph", "double", True, "org.apache.kafka.connect.data.Float64"),
        ("trip_median_speed_mph", "double", True, "org.apache.kafka.connect.data.Float64"),
    ]
    fields = F.array(*[
        F.row(F.lit(name), F.lit(kind), F.lit(optional), F.lit(connect_type), F.lit(1))
        for name, kind, optional, connect_type in schema_fields
    ])
    return table.select(
        col("id"),
        F.row(F.lit("struct"), fields).cast(SINK_SCHEMA_TYPE).alias("schema"),
        F.row(
            col("pulocationid"),
            to_unix_timestamp(col("window_start")),
            to_unix_timestamp(col("window_end")),
            col("demand_per_zone"),
            col("taxi_type"),
            col("fleet_composition_per_zone"),
            col("netflow_in"),
            col("netflow_out"),
            col("trip_avg_speed_mph"),
            col("trip_min_speed_mph"),
            col("trip_max_speed_mph"),
            col("trip_stddev_speed_mph"),
            col("trip_percentile_25_speed_mph"),
            col("trip_percentile_75_speed_mph"),
            col("trip_median_speed_mph"),
        ).cast(SINK_PAYLOAD_TYPE).alias("payload"),
    )


def main():
    table_env = create_table_environment()
    execute_sql(table_env, FHVHV_SOURCE)
    execute_sql(table_env, GREEN_SOURCE)
    execute_sql(table_env, YELLOW_SOURCE)

    fhvhv_table = table_env.from_path("clean_fhvhv_taxi_source")
    green_table = table_env.from_path("clean_green_taxi_source")
    yellow_table = table_env.from_path("clean_yellow_taxi_source")

    # Green and Yellow have a shared canonical schema; FHVHV stays separate
    # until feature calculation because its source-specific fields differ.
    # Feature aggregation is zone based. Keep source records with missing zone
    # ids in clean topics, but don't send them into these aggregations.
    fhvhv_feature_table = fhvhv_table.filter(
        col("pulocationid").is_not_null & col("dolocationid").is_not_null
    )
    traditional_table = green_table.union_all(yellow_table)
    features = compute_online_feature(fhvhv_feature_table).union_all(
        compute_online_feature(traditional_table)
    ).add_columns(
        F.concat(
            col("pulocationid").cast(DataTypes.STRING()),
            F.lit(":"),
            col("window_start").cast(DataTypes.STRING()),
            F.lit(":"),
            col("window_end").cast(DataTypes.STRING()),
            F.lit(":"),
            col("taxi_type"),
        ).alias("id")
    )

    execute_sql(table_env, ONLINE_FEATURE_SINK)
    insert_table(table_env, create_sink_table(features), "online_feature")


if __name__ == "__main__":
    main()
