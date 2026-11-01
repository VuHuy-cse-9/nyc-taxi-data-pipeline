from pyspark.sql import SparkSession
from configs.config import settings

def create_spark_session() -> SparkSession:
    """Create a Spark Connect session to the remote Spark cluster."""
    # Previous Delta/classic Spark setup, retained as a reference:
    # from delta import configure_spark_with_delta_pip
    # builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    # builder.config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    # spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark = (
        SparkSession.builder.remote(settings.spark_remote)
        .appName(settings.spark_app_name)
        .getOrCreate()
    )

    # Check spark session is created successfully
    if spark is None:
        raise Exception("Failed to create Spark session.")

    return spark
