from jar_paths import JARS_PATH
from jobs.common import execute_sql
from pyflink.table import EnvironmentSettings, TableEnvironment, Table
from pyflink.table.expressions import col, coalesce, timestamp_diff, TimePointUnit
import logging
from pyflink.table.types import DataTypes

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


source_ddl = """
CREATE TABLE raw_for_hire_vehicle (
    payload ROW(
        after STRING
    ),
    data AS payload.after,
    pickup_datetime AS COALESCE(
        TO_TIMESTAMP(JSON_VALUE(payload.after, '$.pickup_datetime' RETURNING STRING), 'yyyy-MM-dd''T''HH:mm:ss.SSS'),
        TO_TIMESTAMP(FROM_UNIXTIME(CAST(JSON_VALUE(payload.after, '$.pickup_datetime.$date' RETURNING STRING) AS BIGINT) / 1000))
    ),
    dropoff_datetime AS COALESCE(
        TO_TIMESTAMP(JSON_VALUE(payload.after, '$.dropoff_datetime' RETURNING STRING), 'yyyy-MM-dd''T''HH:mm:ss.SSS'),
        TO_TIMESTAMP(FROM_UNIXTIME(CAST(JSON_VALUE(payload.after, '$.dropOff_datetime.$date' RETURNING STRING) AS BIGINT) / 1000))
    ),
    request_datetime AS TO_TIMESTAMP(JSON_VALUE(payload.after, '$.request_datetime' RETURNING STRING), 'yyyy-MM-dd''T''HH:mm:ss.SSS'),
    on_scene_datetime AS TO_TIMESTAMP(JSON_VALUE(payload.after, '$.on_scene_datetime' RETURNING STRING), 'yyyy-MM-dd''T''HH:mm:ss.SSS'),
    WATERMARK FOR pickup_datetime AS pickup_datetime - INTERVAL '1' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'raw.datasource3.fhvhv_taxi',
    'properties.bootstrap.servers' = 'broker:29092',
    'properties.group.id' = 'preprocess-fhvhv-taxi',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'scan.watermark.idle-timeout'='5second'
)
"""

def parse_data(t_env: TableEnvironment) -> Table:
    
    # Create table from schema.
    execute_sql(t_env, source_ddl)

    table = t_env.from_path("raw_for_hire_vehicle")
    table = table.select(
        col('data').alias('payload'),
        col('pickup_datetime'),
        col('dropoff_datetime'),
        col('request_datetime'),
        col('on_scene_datetime')
    )

    table = table.select(
        col('payload').json_value('$._id["$oid"]', DataTypes.STRING()).alias('id'),
        col('payload').json_value("$.hvfhs_license_num", DataTypes.STRING()).alias('hvfhs_license_num'),
        col('payload').json_value("$.dispatching_base_num", DataTypes.STRING()).alias('dispatching_base_num'),
        coalesce(
            col('payload').json_value("$.originating_base_num", DataTypes.STRING()),
            col('payload').json_value("$.Affiliated_base_number", DataTypes.STRING())
        ).alias('originating_base_num'),
        coalesce(
            col('payload').json_value("$.PULocationID", DataTypes.DOUBLE()),
            col('payload').json_value("$.PUlocationID", DataTypes.DOUBLE())
        ).cast(DataTypes.INT()).alias('pulocationid'),
        coalesce(
            col('payload').json_value("$.DOLocationID", DataTypes.DOUBLE()),
            col('payload').json_value("$.DOlocationID", DataTypes.DOUBLE())
        ).cast(DataTypes.INT()).alias('dolocationid'),
        coalesce(
            col('payload').json_value("$.trip_miles", DataTypes.DOUBLE()),
            col('payload').json_value("$.trip_distance", DataTypes.DOUBLE())
        ).alias('trip_miles'),
        coalesce(
            col('payload').json_value("$.trip_time", DataTypes.INT()),
            timestamp_diff(TimePointUnit.SECOND, col('pickup_datetime'), col('dropoff_datetime')).cast(DataTypes.INT())
        ).alias('trip_time'),
        col('payload').json_value("$.base_passenger_fare", DataTypes.DOUBLE()).alias('base_passenger_fare'),
        col('payload').json_value("$.tolls", DataTypes.DOUBLE()).alias('tolls'),
        col('payload').json_value("$.bcf", DataTypes.DOUBLE()).alias('bcf'),
        col('payload').json_value("$.sales_tax", DataTypes.DOUBLE()).alias('sales_tax'),
        col('payload').json_value("$.congestion_surcharge", DataTypes.DOUBLE()).alias('congestion_surcharge'),
        col('payload').json_value("$.airport_fee", DataTypes.DOUBLE()).alias('airport_fee'),
        col('payload').json_value("$.tips", DataTypes.DOUBLE()).alias('tips'),
        col('payload').json_value("$.driver_pay", DataTypes.DOUBLE()).alias('driver_pay'),
        coalesce(
            col('payload').json_value("$.shared_request_flag", DataTypes.STRING()),
            col('payload').json_value("$.SR_Flag", DataTypes.STRING())
        ).alias('shared_request_flag'),
        col('payload').json_value("$.shared_match_flag", DataTypes.STRING()).alias('shared_match_flag'),
        col('payload').json_value("$.access_a_ride_flag", DataTypes.STRING()).alias('access_a_ride_flag'),
        col('payload').json_value("$.wav_request_flag", DataTypes.STRING()).alias('wav_request_flag'),
        col('payload').json_value("$.wav_match_flag", DataTypes.STRING()).alias('wav_match_flag'),
        col('payload').json_value("$.cbd_congestion_fee", DataTypes.DOUBLE()).alias('cbd_congestion_fee'),
        col('pickup_datetime'),
        col('dropoff_datetime'),
        col('request_datetime'),
        col('on_scene_datetime')
    )

    return table

if __name__ == "__main__":
    # Environment configuration
    logger.info("Setting up Flink environment...")
    t_env = TableEnvironment.create(
        environment_settings=EnvironmentSettings.in_streaming_mode()
    )
    t_env.get_config().set("table.local-time-zone", "Asia/Ho_Chi_Minh")
    t_env.get_config().set(
        "pipeline.jars",
        f"file://{JARS_PATH}/flink-connector-kafka-4.0.0-2.0.jar;"
        + f"file://{JARS_PATH}/kafka-clients-3.9.0.jar"
    )

    # Load sample data from parquet file
    logger.info("Loading sample data...")

    table = parse_data(t_env)

    logger.info("Inserting data into sink table...")
    table.limit(1000).execute().print()
