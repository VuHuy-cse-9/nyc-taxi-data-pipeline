from jar_paths import JARS_PATH
from jobs.common import execute_sql
from pyflink.table import EnvironmentSettings, TableEnvironment, Table, DataTypes
from pyflink.table.expressions import col
import pandas as pd
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


source_ddl = """
CREATE TABLE raw_yellow_taxi (
    payload ROW(
        after ROW(
            id ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            vendorid ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            tpep_pickup_datetime ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            tpep_dropoff_datetime ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            passenger_count ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            trip_distance ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            ratecodeid ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            store_and_fwd_flag ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            pulocationid ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            dolocationid ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            payment_type ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            fare_amount ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            extra ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            mta_tax ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            tip_amount ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            tolls_amount ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            improvement_surcharge ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            total_amount ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            congestion_surcharge ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            airport_fee ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            ),
            cbd_congestion_fee ROW(
                `value` STRING,
                deletion_ts BOOLEAN,
                `set` BOOLEAN
            )
        )
    ),
    pickup_datetime AS TO_TIMESTAMP(payload.after.tpep_pickup_datetime.`value`, 'yyyy-MM-dd''T''HH:mm:ss.SSS'),
    dropoff_datetime AS TO_TIMESTAMP(payload.after.tpep_dropoff_datetime.`value`, 'yyyy-MM-dd''T''HH:mm:ss.SSS'),
    WATERMARK FOR pickup_datetime AS pickup_datetime - INTERVAL '1' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'raw.default.yellow_taxi',
    'properties.bootstrap.servers' = 'broker:29092',
    'properties.group.id' = 'preprocess-yellow-taxi',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json',
    'scan.watermark.idle-timeout'='5second'
)
"""

def parse_data(t_env: TableEnvironment) -> Table:
    
    # Create table from schema.
    execute_sql(t_env, source_ddl)

    table = t_env.from_path("raw_yellow_taxi")

    table = table.select(
        col('payload').get('after').get('id').get("value").alias('id'),
        col('payload').get('after').get('vendorid').get("value").cast(DataTypes.INT()).alias('vendorid'),
        col('payload').get('after').get('passenger_count').get("value").cast(DataTypes.INT()).alias('passenger_count'),
        col('payload').get('after').get('trip_distance').get("value").cast(DataTypes.DOUBLE()).alias('trip_distance'),
        col('payload').get('after').get('ratecodeid').get("value").cast(DataTypes.INT()).alias('ratecodeid'),
        col('payload').get('after').get('store_and_fwd_flag').get("value").alias('store_and_fwd_flag'),
        col('payload').get('after').get('pulocationid').get("value").cast(DataTypes.INT()).alias('pulocationid'),
        col('payload').get('after').get('dolocationid').get("value").cast(DataTypes.INT()).alias('dolocationid'),
        col('payload').get('after').get('payment_type').get("value").cast(DataTypes.INT()).alias('payment_type'),
        col('payload').get('after').get('fare_amount').get("value").cast(DataTypes.DOUBLE()).alias('fare_amount'),
        col('payload').get('after').get('extra').get("value").cast(DataTypes.DOUBLE()).alias('extra'),
        col('payload').get('after').get('mta_tax').get("value").cast(DataTypes.DOUBLE()).alias('mta_tax'),
        col('payload').get('after').get('tip_amount').get("value").cast(DataTypes.DOUBLE()).alias('tip_amount'),
        col('payload').get('after').get('tolls_amount').get("value").cast(DataTypes.DOUBLE()).alias('tolls_amount'),
        col('payload').get('after').get('improvement_surcharge').get("value").cast(DataTypes.DOUBLE()).alias('improvement_surcharge'),
        col('payload').get('after').get('total_amount').get("value").cast(DataTypes.DOUBLE()).alias('total_amount'),
        col('payload').get('after').get('congestion_surcharge').get("value").cast(DataTypes.DOUBLE()).alias('congestion_surcharge'),
        col('payload').get('after').get('cbd_congestion_fee').get("value").cast(DataTypes.DOUBLE()).alias('cbd_congestion_fee'),
        col('payload').get('after').get('airport_fee').get("value").cast(DataTypes.DOUBLE()).alias('airport_fee'),
        col('pickup_datetime'),
        col('dropoff_datetime')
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
    print("Loading sample data...")

    table = parse_data(t_env)

    print("Inserting data into sink table...")
    table.limit(20).execute().print()
