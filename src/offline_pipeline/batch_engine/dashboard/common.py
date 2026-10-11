from datetime import date

import psycopg
from psycopg import sql
from pyspark.sql import DataFrame, SparkSession

from commons.logging import logger
from configs.config import settings


def ingest_validated_data(
    spark: SparkSession, dataset: str, month: int, year: int
) -> DataFrame:
    path = (
        f"s3a://{settings.warehouse_bucket}/{settings.dataset_name}/"
        f"validated_{dataset}/{month:02d}_{year}.parquet"
    )
    logger.info("Reading validated Parquet data from %s", path)
    return spark.read.parquet(path)


def replace_dashboard_month(
    df: DataFrame, report_month: date, taxi_type: str
) -> None:
    """Replace one taxi/month slice, making sequential Airflow retries safe."""
    connection_string = (
        f"host={settings.datamart_endpoint} port={settings.datamart_port} "
        f"dbname={settings.datamart_db} user={settings.datamart_user} "
        f"password={settings.datamart_password}"
    )
    with psycopg.connect(connection_string) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL(
                    "DELETE FROM {} WHERE report_month = %s AND taxi_type = %s"
                ).format(sql.Identifier("public", settings.dashboard_table)),
                (report_month, taxi_type),
            )

    # An empty input still clears previous aggregates for this month and type.
    if df.isEmpty():
        logger.info("No dashboard rows for %s %s", taxi_type, report_month)
        return

    df.write.jdbc(
        url=(
            f"jdbc:postgresql://{settings.datamart_endpoint}:"
            f"{settings.datamart_port}/{settings.datamart_db}"
        ),
        table=f"public.{settings.dashboard_table}",
        mode="append",
        properties={
            "user": settings.datamart_user,
            "password": settings.datamart_password,
            "driver": "org.postgresql.Driver",
        },
    )
