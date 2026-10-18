from datetime import datetime
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.common.compat.standard.operators import PythonOperator
import requests

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
}

def check_url_callable(**kwargs):
    url = kwargs["url"]
    try:
        response = requests.head(url, timeout=10)
        if response.status_code == 200:
            return True
        else:
            raise AirflowSkipException(f"File not found at URL: {url} (status code: {response.status_code})")
    except requests.RequestException as e:
        raise AirflowSkipException(f"Error checking URL: {url} ({str(e)})")

with DAG(
    dag_id="yellow_taxi_dag",
    default_args=default_args,
    description="Run yellow taxi batch job via Docker",
    start_date=datetime(2025, 1, 1),
    schedule="@monthly",
    catchup=True,
    tags=["batch", "docker"],
) as dag:
    
    # Airflow macros for partition values
    YEAR = "{{ data_interval_start.year }}"
    MONTH = "{{ '%02d' % data_interval_start.month }}"

    common_env = {
        "DATASOURCE_TO_DOWNLOAD": "yellow",
        "INGESTION_YEAR": YEAR,
        "INGESTION_MONTH": MONTH,
        "MINIO_ENDPOINT": "{{ var.value.MINIO_ENDPOINT }}",
        "MINIO_ACCESS_KEY": "{{ var.value.MINIO_ACCESS_KEY }}",
        "MINIO_SECRET_KEY": "{{ var.value.MINIO_SECRET_KEY }}",
        "DATAMART_ENDPOINT": "{{ var.value.DATAMART_ENDPOINT }}",
        "DATAMART_PORT": "{{ var.value.DATAMART_PORT }}",
        "SPARK_MASTER": "{{ var.value.SPARK_MASTER }}",
    }

    # check url job
    run_check_url_job = PythonOperator(
        task_id="check_yellow_taxi_url",
        python_callable=check_url_callable,
        op_kwargs={
            "url": f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{YEAR}-{MONTH}.parquet"
        },
    )
    
    # Ingestion job
    run_ingestion_batch_processor = DockerOperator(
        task_id="run_ingestion_yellow_taxi_job",
        image="doan-batch_processor:latest",
        container_name="ingestion_yellow_taxi_container",
        api_version="auto",
        auto_remove="force",
        command="uv run -m ingest.ingest",
        environment=common_env,
        docker_url="unix://var/run/docker.sock",  # adjust if remote
        network_mode="doan_nyc_network",  # change if using custom network
    )

    # Preprocess job
    run_preprocess_batch_processor = DockerOperator(
        task_id="run_preprocess_yellow_taxi_job",
        image="doan-batch_processor:latest",
        container_name="preprocess_yellow_taxi_container",
        api_version="auto",
        auto_remove="force",
        command="uv run -m preprocess.yellow_taxi",
        environment=common_env,
        docker_url="unix://var/run/docker.sock",  # adjust if remote
        network_mode="doan_nyc_network",  # change if using custom network
    )

    # Create the dashboard table and reporting-month partition.
    run_create_dashboard_partition_job = DockerOperator(
        task_id="run_create_dashboard_partition_yellow_taxi_job",
        image="doan-batch_processor:latest",
        container_name="create_dashboard_partition_yellow_taxi_container",
        api_version="auto",
        auto_remove="force",
        command="uv run -m database.dashboard_client",
        environment=common_env,
        docker_url="unix://var/run/docker.sock",  # adjust if remote
        network_mode="doan_nyc_network",  # change if using custom network
    )

    # Validate and write Parquet back to MinIO.
    run_validate_batch_processor = DockerOperator(
        task_id="run_validate_yellow_taxi_job",
        image="doan-batch_processor:latest",
        container_name="validate_yellow_taxi_container",
        api_version="auto",
        auto_remove="force",
        command="uv run -m validate.yellow_taxi",
        environment=common_env,
        docker_url="unix://var/run/docker.sock",  # adjust if remote
        network_mode="doan_nyc_network",  # change if using custom network
    )

    # Aggregate validated trips into the team dashboard mart.
    run_dashboard_batch_processor = DockerOperator(
        task_id="run_dashboard_yellow_taxi_job",
        image="doan-batch_processor:latest",
        api_version="auto",
        auto_remove="force",
        command="uv run -m dashboard.dashboard",
        environment=common_env,
        docker_url="unix://var/run/docker.sock",
        network_mode="doan_nyc_network",
    )

    run_check_url_job >> run_ingestion_batch_processor
    run_ingestion_batch_processor >> [run_preprocess_batch_processor, run_create_dashboard_partition_job]
    run_preprocess_batch_processor >> run_validate_batch_processor
    run_validate_batch_processor >> run_dashboard_batch_processor
    run_create_dashboard_partition_job >> run_dashboard_batch_processor
