from datetime import date

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from commons.logging import logger
from configs.config import settings
from configs.spark import create_spark_session
from dashboard.common import ingest_validated_data, replace_dashboard_month


SOURCE_CONFIG = {
    "yellow": (settings.yellow_taxi_dataset_name, "yellow_taxi"),
    "green": (settings.green_taxi_dataset_name, "green_taxi"),
    "fhvhv": (settings.fhvhv_dataset_name, "fhvhv"),
}


def build_dashboard_features(
    df: DataFrame, report_month: date, taxi_type: str
) -> DataFrame:
    """Aggregate validated trips to one row per month, taxi type, and pickup zone."""
    zone_trips = df.filter(F.col("pulocationid").isNotNull())

    return zone_trips.groupBy("pulocationid").agg(
        F.count(F.lit(1)).cast("long").alias("total_trips"),
        F.sum(F.col("fare_amount")).cast("decimal(18, 2)").alias("total_revenue"),
        F.avg(F.col("fare_amount")).cast("decimal(18, 2)").alias(
            "average_revenue_per_trip"
        ),
        F.avg(F.col("trip_miles")).cast("decimal(12, 3)").alias(
            "average_trip_miles"
        ),
    ).select(
        F.to_date(F.lit(report_month.isoformat())).alias("report_month"),
        F.lit(taxi_type).alias("taxi_type"),
        F.col("pulocationid").cast("integer").alias("pickup_location_id"),
        "total_trips",
        "total_revenue",
        "average_revenue_per_trip",
        "average_trip_miles",
    )


def main() -> None:
    try:
        dataset, taxi_type = SOURCE_CONFIG[settings.datasource_to_download]
    except KeyError as exc:
        raise ValueError(
            f"Unsupported datasource: {settings.datasource_to_download}"
        ) from exc

    report_month = date(settings.ingestion_year, settings.ingestion_month, 1)
    spark: SparkSession = create_spark_session()
    try:
        df = ingest_validated_data(
            spark, dataset, settings.ingestion_month, settings.ingestion_year
        )
        features = build_dashboard_features(df, report_month, taxi_type)
        replace_dashboard_month(features, report_month, taxi_type)
        logger.info(
            "Wrote %s dashboard features for %s", taxi_type, report_month
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
