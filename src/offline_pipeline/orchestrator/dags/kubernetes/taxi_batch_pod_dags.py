from datetime import datetime

import requests
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.providers.common.compat.standard.operators import PythonOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s


TAXI_TYPES = ("green", "yellow", "fhvhv")
TAXI_MODULES = {
    "green": "green_taxi",
    "yellow": "yellow_taxi",
    "fhvhv": "fhvhv",
}
IMAGE = "{{ var.value.BATCH_PROCESSOR_IMAGE }}"
REGISTRY_PULL_SECRET = "harbor-image-pull"
MINIO_RUNTIME_SECRET = "airflow-minio-credentials"


def check_url_callable(url, **_context):
    try:
        response = requests.head(url, timeout=10)
        if response.status_code == 200:
            return True
        raise AirflowSkipException(
            f"File not found at URL: {url} (status code: {response.status_code})"
        )
    except requests.RequestException as error:
        raise AirflowSkipException(f"Error checking URL: {url} ({error})") from error


def build_batch_env(taxi_type):
    return {
        "DATASOURCE_TO_DOWNLOAD": taxi_type,
        "INGESTION_YEAR": "{{ data_interval_start.year }}",
        "INGESTION_MONTH": "{{ '%02d' % data_interval_start.month }}",
        "SPARK_REMOTE": "{{ var.value.SPARK_REMOTE }}",
    }


def batch_pod(task_id, command, env_vars, name):
    return KubernetesPodOperator(
        task_id=task_id,
        name=name,
        namespace="orchestrator-ns",
        image=IMAGE,
        cmds=["uv", "run", "-m"],
        arguments=[command],
        env_vars=env_vars,
        env_from=[
            k8s.V1EnvFromSource(
                secret_ref=k8s.V1SecretEnvSource(name=MINIO_RUNTIME_SECRET)
            )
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


for taxi_type in TAXI_TYPES:
    taxi_title = taxi_type.upper()
    taxi_token = taxi_type
    module_name = TAXI_MODULES[taxi_type]
    year = "{{ data_interval_start.year }}"
    month = "{{ '%02d' % data_interval_start.month }}"
    url = (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/"
        f"{taxi_token}_tripdata_{year}-{month}.parquet"
    )

    with DAG(
        dag_id=f"{taxi_type}_taxi_k8s_dag",
        default_args={"owner": "airflow", "depends_on_past": False, "retries": 1},
        description=f"Run {taxi_type} taxi batch jobs in Kubernetes pods",
        start_date=datetime(2025, 1, 1),
        schedule="@monthly",
        catchup=False,
        tags=["batch", "kubernetes", taxi_type],
    ) as dag:
        check_url = PythonOperator(
            task_id=f"check_{taxi_type}_taxi_url",
            python_callable=check_url_callable,
            op_kwargs={"url": url},
        )
        ingestion = batch_pod(
            task_id=f"run_ingestion_{taxi_type}_taxi_job",
            name=f"ingestion-{taxi_token}-taxi",
            command="ingest.ingest",
            env_vars=build_batch_env(taxi_token),
        )
        preprocess = batch_pod(
            task_id=f"run_preprocess_{taxi_type}_taxi_job",
            name=f"preprocess-{taxi_token}-taxi",
            command=f"preprocess.{module_name}",
            env_vars=build_batch_env(taxi_token),
        )
        validate = batch_pod(
            task_id=f"run_validate_{taxi_type}_taxi_job",
            name=f"validate-{taxi_token}-taxi",
            command=f"validate.{module_name}",
            env_vars=build_batch_env(taxi_token),
        )

        check_url >> ingestion >> preprocess >> validate
