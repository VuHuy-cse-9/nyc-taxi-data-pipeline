from pydantic_settings import BaseSettings


class Config(BaseSettings):
    # MinIO configuration
    minio_endpoint: str = "localhost:9000"
    minio_access_key: str = "minio_access_key"
    minio_secret_key: str = "minio_secret_key"
    minio_secure: bool = False  # Set to True if using HTTPS

    # Lake house
    datalake_bucket: str = "data-lake"
    datasource_to_download: str = "green" # or "yellow", "fhvhv"
    ingestion_year: int = 2025
    ingestion_month: int = 7

    # Warehouse
    warehouse_bucket: str = "data-warehouse"

    # Dataset name
    dataset_name: str = "nyc_taxi_dataset"
    fhvhv_dataset_name: str = "for_hire_vehicle"
    green_taxi_dataset_name: str = "green_taxi"
    yellow_taxi_dataset_name: str = "yellow_taxi"


    # Dashboard PostgreSQL sink
    datamart_endpoint: str = "localhost"
    datamart_port: int = 5434
    datamart_user: str = "datamart_user"
    datamart_password: str = "datamart_password"
    datamart_db: str = "datamart"
    dashboard_table: str = "team_a_monitoring_dashboard"
    
    # Spark configuration
    spark_remote: str = "sc://spark-connect:15002"
    spark_app_name: str = "BatchProcessingApp"

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        extra='ignore'


settings = Config()
