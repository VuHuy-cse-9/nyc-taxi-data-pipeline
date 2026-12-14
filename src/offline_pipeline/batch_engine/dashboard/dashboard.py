from datetime import date

from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F

from commons.logging import logger
from configs.config import settings
from configs.spark import create_spark_session
from dashboard.common import ingest_validated_data, replace_dashboard_month


SOURCE_CONFIG = {
    settings.yellow_taxi_dataset_name: "yellow_taxi",
    settings.green_taxi_dataset_name: "green_taxi",
    settings.fhvhv_dataset_name: "fhvhv",
}


def build_dashboard_features(df: DataFrame, report_month: date) -> DataFrame:
    """Aggregate all taxi silver data to month, taxi type, and pickup zone."""
    zone_trips = df.filter(F.col("pulocationid").isNotNull())

    return zone_trips.groupBy("taxi_type", "pulocationid").agg(
        F.count(F.lit(1)).cast("long").alias("total_trips"),
        F.sum(F.col("fare_amount")).cast("decimal(18, 2)").alias("total_revenue"),
        F.avg(F.col("fare_amount")).cast("decimal(18, 2)").alias(
            "average_revenue_per_trip"
        ),
        F.avg(F.col("trip_miles")).cast("decimal(12, 3)").alias(
            "average_trip_miles"
        ),
        (F.avg(F.col("trip_duration_seconds")) / F.lit(60)).cast(
            "decimal(12, 2)"
        ).alias("average_trip_duration_minutes"),
        F.sum(F.coalesce(F.col("tip_amount"), F.lit(0))).cast(
            "decimal(18, 2)"
        ).alias("total_tip_revenue"),
    ).select(
        F.to_date(F.lit(report_month.isoformat())).alias("report_month"),
        "taxi_type",
        F.col("pulocationid").cast("integer").alias("pickup_location_id"),
        "total_trips",
        "total_revenue",
        "average_revenue_per_trip",
        "average_trip_miles",
        "average_trip_duration_minutes",
        "total_tip_revenue",
    )


def main() -> None:
    report_month = date(settings.ingestion_year, settings.ingestion_month, 1)
    spark: SparkSession = create_spark_session()
    try:
        source_frames = []
        for dataset, taxi_type in SOURCE_CONFIG.items():
            source_df = ingest_validated_data(
                spark, dataset, settings.ingestion_month, settings.ingestion_year
            )
            if "tip_amount" not in source_df.columns:
                if "tips" in source_df.columns:
                    source_df = source_df.withColumnRenamed("tips", "tip_amount")
                else:
                    source_df = source_df.withColumn("tip_amount", F.lit(0.0))
            source_frames.append(
                source_df.withColumn("taxi_type", F.lit(taxi_type))
            )

        all_taxi_trips = source_frames[0]
        for source_df in source_frames[1:]:
            all_taxi_trips = all_taxi_trips.unionByName(
                source_df, allowMissingColumns=True
            )

        features = build_dashboard_features(all_taxi_trips, report_month)
        replace_dashboard_month(features, report_month)
        logger.info(
            "Wrote all taxi dashboard features for %s", report_month
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
