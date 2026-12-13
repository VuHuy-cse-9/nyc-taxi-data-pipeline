from datetime import datetime, timedelta
from urllib.parse import quote

import requests
from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import BaseSensorOperator, Connection
from kubernetes.client import models as k8s


IMAGE = "{{ var.value.BATCH_PROCESSOR_IMAGE }}"
REGISTRY_PULL_SECRET = "harbor-image-pull"
MINIO_RUNTIME_SECRET = "airflow-minio-credentials"
DATAMART_RUNTIME_SECRET = "airflow-datamart-credentials"


class MonthlyValidationSensor(BaseSensorOperator):
    """Wait for any successful validation of the dashboard's data month."""

    def __init__(self, *, external_dag_id, external_task_id, **kwargs):
        super().__init__(**kwargs)
        self.external_dag_id = external_dag_id
        self.external_task_id = external_task_id

    def poke(self, context):
        interval_start = context["data_interval_start"]
        target_month = interval_start.year, interval_start.month
        connection = Connection.get("dashboard_airflow_api")
        base_url = connection.host.rstrip("/")
        runs_url = f"{base_url}/api/v2/dags/{quote(self.external_dag_id, safe='')}/dagRuns"
        validation_task = quote(self.external_task_id, safe="")

        with requests.Session() as session:
            token = session.post(
                f"{base_url}/auth/token",
                json={"username": connection.login, "password": connection.password},
                timeout=15,
            )
            token.raise_for_status()
            session.headers["Authorization"] = f"Bearer {token.json()['access_token']}"

            params = {"limit": 100, "offset": 0, "order_by": "-id"}
            while True:
                # The API returns data_interval_start but cannot filter by it.
                response = session.get(runs_url, params=params, timeout=15)
                response.raise_for_status()
                page = response.json()
                runs = page["dag_runs"]
                for run in runs:
                    if not run["data_interval_start"]:
                        continue
                    source_start = datetime.fromisoformat(
                        run["data_interval_start"].replace("Z", "+00:00")
                    )
                    if (source_start.year, source_start.month) != target_month:
                        continue

                    run_id = quote(run["dag_run_id"], safe="")
                    task = session.get(
                        f"{runs_url}/{run_id}/taskInstances/{validation_task}",
                        timeout=15,
                    )
                    if task.status_code == 404:
                        continue
                    task.raise_for_status()
                    if task.json()["state"] == "success":
                        self.log.info("Found successful validation in %s", run["dag_run_id"])
                        return True

                params["offset"] += len(runs)
                if not runs or params["offset"] >= page["total_entries"]:
                    self.log.info(
                        "Waiting for %s validation for %s",
                        self.external_dag_id,
                        interval_start.strftime("%Y-%m"),
                    )
                    return False


def build_partition_env():
    return {
        "INGESTION_YEAR": "{{ data_interval_start.year }}",
        "INGESTION_MONTH": "{{ '%02d' % data_interval_start.month }}",
        "DASHBOARD_TABLE": "{{ var.value.DASHBOARD_TABLE }}",
    }


def make_batch_pod(task_id, name, module, env_vars, env_from=None):
    return KubernetesPodOperator(
        task_id=task_id,
        name=name,
        namespace="orchestrator-ns",
        image=IMAGE,
        cmds=["uv", "run", "-m"],
        arguments=[module],
        env_vars=env_vars,
        env_from=[
            k8s.V1EnvFromSource(
                secret_ref=k8s.V1SecretEnvSource(name=DATAMART_RUNTIME_SECRET)
            ),
            *(env_from or []),
        ],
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
            MonthlyValidationSensor(
                task_id=f"wait_for_{taxi_type}_silver",
                external_dag_id=f"{taxi_type}_taxi_k8s_dag",
                external_task_id=f"run_validate_{taxi_type}_taxi_job",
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
