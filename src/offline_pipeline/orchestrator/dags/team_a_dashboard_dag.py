from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor


TAXI_SOURCES = {
    "green": ("green_taxi_dag", "run_validate_green_taxi_job"),
    "yellow": ("yellow_taxi_dag", "run_validate_yellow_taxi_job"),
    "fhvhv": ("fhvhv_dag", "run_validate_fhvhv_job"),
}


def same_calendar_date(logical_date, **_context):
    """Use midnight as the canonical logical date for this calendar day."""
    return logical_date.replace(hour=0, minute=0, second=0, microsecond=0)


def build_partition_env():
    return {
        "INGESTION_YEAR": "{{ data_interval_start.year }}",
        "INGESTION_MONTH": "{{ '%02d' % data_interval_start.month }}",
        "DATAMART_ENDPOINT": "{{ var.value.DATAMART_ENDPOINT }}",
        "DATAMART_PORT": "{{ var.value.DATAMART_PORT }}",
        "DATAMART_DB": "{{ var.value.DATAMART_DB }}",
        "DATAMART_USER": "{{ var.value.DATAMART_USER }}",
        "DATAMART_PASSWORD": "{{ var.value.DATAMART_PASSWORD }}",
        "DASHBOARD_TABLE": "{{ var.value.DASHBOARD_TABLE }}",
    }


def build_dashboard_env():
    return {
        **build_partition_env(),
        "MINIO_ENDPOINT": "{{ var.value.MINIO_ENDPOINT }}",
        "MINIO_ACCESS_KEY": "{{ var.value.MINIO_ACCESS_KEY }}",
        "MINIO_SECRET_KEY": "{{ var.value.MINIO_SECRET_KEY }}",
        "SPARK_REMOTE": "{{ var.value.SPARK_REMOTE }}",
    }


with DAG(
    dag_id="team_a_dashboard_dag",
    description="Aggregate all taxi silver datasets into Team A dashboard metrics",
    start_date=datetime(2025, 1, 1),
    schedule="@monthly",
    catchup=True,
    default_args={
        "owner": "airflow",
        "depends_on_past": False,
        "retries": 1,
    },
    tags=["dashboard", "gold", "business"],
) as dag:
    source_sensors = []
    for taxi_type, (source_dag_id, validation_task_id) in TAXI_SOURCES.items():
        source_sensors.append(
            ExternalTaskSensor(
                task_id=f"wait_for_{taxi_type}_silver",
                external_dag_id=source_dag_id,
                external_task_id=validation_task_id,
                execution_date_fn=same_calendar_date,
                allowed_states=["success"],
                failed_states=["failed", "skipped", "upstream_failed"],
                check_existence=True,
                mode="reschedule",
                poke_interval=60,
                timeout=timedelta(hours=48).total_seconds(),
            )
        )

    create_dashboard_partition = DockerOperator(
        task_id="create_dashboard_partition",
        image="doan-batch_processor:latest",
        container_name="create_team_a_dashboard_partition",
        api_version="auto",
        auto_remove="force",
        command="uv run -m database.dashboard_client",
        environment=build_partition_env(),
        docker_url="unix://var/run/docker.sock",
        network_mode="doan_nyc_network",
    )

    aggregate_dashboard_metrics = DockerOperator(
        task_id="aggregate_all_taxi_dashboard_metrics",
        image="doan-batch_processor:latest",
        api_version="auto",
        auto_remove="force",
        command="uv run -m dashboard.dashboard",
        environment=build_dashboard_env(),
        docker_url="unix://var/run/docker.sock",
        network_mode="doan_nyc_network",
    )

    source_sensors >> aggregate_dashboard_metrics
    create_dashboard_partition >> aggregate_dashboard_metrics
