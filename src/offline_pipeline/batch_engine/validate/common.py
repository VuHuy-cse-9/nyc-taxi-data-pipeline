import pyspark.sql.functions as F
from commons.logging import logger
from configs.config import settings
from configs.spark import create_spark_session
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, IntegerType, LongType, TimestampType


def ingest_preprocessed_data(
    spark: SparkSession, dataset: str, month: int, year: int
) -> DataFrame:
    path = (
        f"s3a://{settings.warehouse_bucket}/{settings.dataset_name}/"
        # Previous Delta path: f"preprocessed_{dataset}/{month:02d}_{year}"
        f"preprocessed_parquet_{dataset}/{month:02d}_{year}"
    )
    logger.info("Reading preprocessed Parquet data from %s", path)
    # Previous Delta reader: return spark.read.format("delta").load(path)
    return spark.read.parquet(path)


def validate_and_deduplicate(
    df: DataFrame, require_passenger_count: bool = True
) -> DataFrame:
    """Filter invalid trips and remove duplicate trip records."""
    # Give downstream readers a consistent lowercase field naming convention.
    df = df.toDF(*[column.lower() for column in df.columns])

    valid_trip = (
        F.col("pickup_datetime").isNotNull()
        & (F.col("trip_duration_seconds") > 100)
        & (F.col("trip_miles") > 0)
        & (F.col("fare_amount") > 0)
    )

    if require_passenger_count:
        valid_trip = (
            valid_trip
            & F.col("passenger_count").isNotNull()
            & (F.col("passenger_count") > 0)
        )

    validated_df = df.filter(valid_trip).dropDuplicates(
        [
            "pickup_datetime",
            "dropoff_datetime",
            "trip_miles",
            "pulocationid",
            "dolocationid",
        ]
    )

    # Keep the shared silver columns type-stable across all taxi sources so
    # Hive/Trino can use one external-table schema for each dataset.
    shared_column_types = {
        "pickup_datetime": TimestampType(),
        "dropoff_datetime": TimestampType(),
        "trip_duration_seconds": LongType(),
        "trip_miles": DoubleType(),
        "fare_amount": DoubleType(),
        "tip_amount": DoubleType(),
        "pulocationid": IntegerType(),
        "dolocationid": IntegerType(),
    }
    for column, data_type in shared_column_types.items():
        validated_df = validated_df.withColumn(
            column, F.col(column).cast(data_type)
        )

    return validated_df


def write_validated_parquet(
    df: DataFrame, dataset: str, month: int, year: int
) -> None:
    """Write the validated trip dataset as Parquet in MinIO."""
    path = (
        f"s3a://{settings.warehouse_bucket}/{settings.dataset_name}/"
        f"validated_{dataset}/{month:02d}_{year}.parquet"
    )
    logger.info("Writing validated Parquet data to %s", path)
    df.write.mode("overwrite").parquet(path)


def run_validation_job(dataset: str, require_passenger_count: bool = True) -> None:
    spark = create_spark_session()
    try:
        df = ingest_preprocessed_data(
            spark, dataset, settings.ingestion_month, settings.ingestion_year
        )
        validated_df = validate_and_deduplicate(df, require_passenger_count)
        write_validated_parquet(
            validated_df,
            dataset,
            settings.ingestion_month,
            settings.ingestion_year,
        )
    finally:
        spark.stop()
