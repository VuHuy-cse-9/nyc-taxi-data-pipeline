from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from kubernetes.client import models as k8s


IMAGE = "{{ var.value.BATCH_PROCESSOR_IMAGE }}"
REGISTRY_PULL_SECRET = "harbor-image-pull"
MINIO_RUNTIME_SECRET = "airflow-minio-credentials"


def same_calendar_date(logical_date, **_context):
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


def make_batch_pod(task_id, name, module, env_vars, env_from=None):
    return KubernetesPodOperator(
        task_id=task_id,
        name=name,
        namespace="airflow",
        image=IMAGE,
        cmds=["uv", "run", "-m"],
        arguments=[module],
        env_vars=env_vars,
        env_from=env_from,
        image_pull_policy="IfNotPresent",
        image_pull_secrets=[k8s.V1LocalObjectReference(name=REGISTRY_PULL_SECRET)],
        get_logs=True,
        do_xcom_push=False,
        on_finish_action="delete_pod",
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "250m", "memory": "512Mi"},
            limits={"cpu": "2", "memory": "4Gi"},
        ),
    )


with DAG(
    dag_id="team_a_dashboard_k8s_dag",
    description="Aggregate validated taxi datasets using Kubernetes pods",
    start_date=datetime(2025, 1, 1),
    schedule="@monthly",
    catchup=False,
    default_args={"owner": "airflow", "depends_on_past": False, "retries": 1},
    tags=["dashboard", "gold", "business", "kubernetes"],
) as dag:
    source_sensors = []
    for taxi_type in ("green", "yellow", "fhvhv"):
        source_sensors.append(
            ExternalTaskSensor(
                task_id=f"wait_for_{taxi_type}_silver",
                external_dag_id=f"{taxi_type}_taxi_k8s_dag",
                external_task_id=f"run_validate_{taxi_type}_taxi_job",
                execution_date_fn=same_calendar_date,
                allowed_states=["success"],
                failed_states=["failed", "skipped", "upstream_failed"],
                check_existence=True,
                mode="reschedule",
                poke_interval=60,
                timeout=timedelta(hours=48).total_seconds(),
            )
        )

    create_partition = make_batch_pod(
        task_id="create_dashboard_partition",
        name="create-dashboard-partition",
        module="database.dashboard_client",
        env_vars=build_partition_env(),
    )
    aggregate_env = {
        **build_partition_env(),
        "SPARK_REMOTE": "{{ var.value.SPARK_REMOTE }}",
    }
    aggregate = make_batch_pod(
        task_id="aggregate_all_taxi_dashboard_metrics",
        name="aggregate-taxi-dashboard",
        module="dashboard.dashboard",
        env_vars=aggregate_env,
        env_from=[
            k8s.V1EnvFromSource(
                secret_ref=k8s.V1SecretEnvSource(name=MINIO_RUNTIME_SECRET)
            )
        ],
    )

    source_sensors >> aggregate
    create_partition >> aggregate
