from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator


def build_feast_env():
    return {
        "FEAST_REPO_PATH": "/app/feature_repo",
        "FEAST_REGISTRY_URL": (
            "postgresql://{{ var.value.DATAMART_USER }}:"
            "{{ var.value.DATAMART_PASSWORD }}@"
            "{{ var.value.DATAMART_ENDPOINT }}:{{ var.value.DATAMART_PORT }}/"
            "{{ var.value.DATAMART_DB }}"
        ),
        "DATAMART_ENDPOINT": "{{ var.value.DATAMART_ENDPOINT }}",
        "DATAMART_PORT": "{{ var.value.DATAMART_PORT }}",
        "DATAMART_DB": "{{ var.value.DATAMART_DB }}",
        "DATAMART_USER": "{{ var.value.DATAMART_USER }}",
        "DATAMART_PASSWORD": "{{ var.value.DATAMART_PASSWORD }}",
        "FEAST_ONLINE_STORE": "feast-redis:6379",
    }


with DAG(
    dag_id="feast_materialization_dag",
    description="Incrementally materialize Feast features into Redis every minute",
    start_date=datetime(2025, 1, 1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "airflow",
        "depends_on_past": False,
        "retries": 2,
    },
    tags=["feast", "feature-store", "materialization"],
) as dag:
    materialize_features = DockerOperator(
        task_id="materialize_features_incrementally",
        image="feast-backend:latest",
        container_name="feast_materialize_{{ ts_nodash }}",
        api_version="auto",
        auto_remove="force",
        command="feast materialize-incremental '{{ data_interval_end }}'",
        environment=build_feast_env(),
        docker_url="unix://var/run/docker.sock",
        network_mode="doan_nyc_network",
    )
