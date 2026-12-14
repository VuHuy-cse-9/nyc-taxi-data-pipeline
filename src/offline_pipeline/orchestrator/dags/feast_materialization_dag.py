from datetime import datetime

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator


def build_feast_env():
    return {
        "FEAST_REPO_PATH": "/app/feature_repo",
        "FEAST_PROJECT": "nyc_taxi",
        "FEAST_PROVIDER": "local",
        "FEAST_REGISTRY_TYPE": "sql",
        "FEAST_REGISTRY_URL": (
            "postgresql://{{ var.value.FEAST_REGISTRY_USER }}:"
            "{{ var.value.FEAST_REGISTRY_PASSWORD }}@"
            "{{ var.value.FEAST_REGISTRY_ENDPOINT }}:"
            "{{ var.value.FEAST_REGISTRY_PORT }}/"
            "{{ var.value.FEAST_REGISTRY_DB }}"
        ),
        "FEAST_OFFLINE_STORE_TYPE": "trino",
        "FEAST_TRINO_HOST": "{{ var.value.FEAST_TRINO_HOST }}",
        "FEAST_TRINO_PORT": "{{ var.value.FEAST_TRINO_PORT }}",
        "FEAST_TRINO_CATALOG": "{{ var.value.get('FEAST_TRINO_CATALOG', 'silver') }}",
        "FEAST_TRINO_USER": "{{ var.value.get('FEAST_TRINO_USER', 'feast') }}",
        "FEAST_TRINO_DATASET": "{{ var.value.get('FEAST_TRINO_DATASET', 'default') }}",
        "FEAST_ONLINE_STORE_TYPE": "redis",
        "FEAST_ONLINE_STORE": "feast-redis:6379",
        "FEAST_KEY_TTL_SECONDS": "31536000",
    }


with DAG(
    dag_id="feast_materialization_dag",
    description="Incrementally materialize Feast features into Redis hourly",
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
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
        image="feast-feature-server:latest",
        container_name="feast_materialize_{{ ts_nodash }}",
        api_version="auto",
        auto_remove="force",
        command=(
            "feast materialize-incremental "
            "'{{ data_interval_end | default(macros.datetime.utcnow(), true) }}'"
        ),
        environment=build_feast_env(),
        docker_url="unix://var/run/docker.sock",
        network_mode="doan_nyc_network",
    )
