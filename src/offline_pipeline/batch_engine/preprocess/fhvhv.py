import pyspark.sql.functions as F
from configs.config import settings
from configs.spark import create_spark_session
from preprocess.common import (
    ensure_boolean_type,
    ingest_data,
    transform_ts_to_asia_timezone,
    write_preprocessed_data,
)
from pyspark.sql import DataFrame


def preprocess(df: DataFrame):
    # Rename columns for more clarity
    # Rename column base_passenger_fare to fare_amount for consistency
    df = df.withColumnRenamed(
        'trip_time', 'trip_duration_seconds'
    ).withColumnRenamed(
        'base_passenger_fare', 'fare_amount'
    ).withColumnRenamed(
        'tips', 'tip_amount'
    )

    # Ensure datetime in Asia/Ho_Chi_Minh timezone
    for column_name in [
        'request_datetime', 'on_scene_datetime', 'pickup_datetime', 'dropoff_datetime'
    ]:
        df = df.withColumn(
            column_name,
            transform_ts_to_asia_timezone(column_name)
        )

    # Ensure boolean in 
    for column_name in [
        'shared_request_flag', 'shared_match_flag', 
        'access_a_ride_flag', 'wav_request_flag',
        'wav_match_flag'
    ]:
        df = df.withColumn(
            column_name,
            ensure_boolean_type(column_name, 'Y')
        )

    return df


def main():
    # Create Spark session
    spark = create_spark_session()

    # Ingest data from local files
    df = ingest_data(
        spark, 
        settings.fhvhv_dataset_name,
        settings.ingestion_month,
        settings.ingestion_year
    )

    # Preprocess datas
    df = preprocess(df)

    df = df.withColumn("taxi_type", F.lit("fhvhv"))

    write_preprocessed_data(
        df,
        settings.fhvhv_dataset_name,
        settings.ingestion_month,
        settings.ingestion_year,
    )

    spark.stop()

    return

if __name__ == "__main__":
    main()
