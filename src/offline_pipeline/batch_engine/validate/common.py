import pyspark.sql.functions as F
from commons.logging import logger
from configs.config import settings
from configs.spark import create_spark_session
from pyspark.sql import DataFrame, SparkSession


def ingest_preprocessed_data(
    spark: SparkSession, dataset: str, month: int, year: int
) -> DataFrame:
    path = (
        f"s3a://{settings.warehouse_bucket}/{settings.dataset_name}/"
        f"preprocessed_{dataset}/{month:02d}_{year}"
    )
    logger.info("Reading preprocessed Delta data from %s", path)
    return spark.read.format("delta").load(path)


def validate_and_deduplicate(
    df: DataFrame, require_passenger_count: bool = True
) -> DataFrame:
    """Filter invalid trips and remove duplicate trip records."""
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

    return df.filter(valid_trip).dropDuplicates(
        [
            "pickup_datetime",
            "dropoff_datetime",
            "trip_miles",
            "pulocationid",
            "dolocationid",
        ]
    )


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
