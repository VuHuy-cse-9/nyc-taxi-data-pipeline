from datetime import datetime
import os

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s


HARBOR_REGISTRY = os.environ.get("HARBOR_REGISTRY")
if not HARBOR_REGISTRY:
    raise ValueError("HARBOR_REGISTRY must be set in the Airflow environment")
IMAGE = f"{HARBOR_REGISTRY}/nyc-data-platform/development-feature-store:dev"
PULL_SECRET = "harbor-image-pull"
RUNTIME_SECRET = "airflow-datamart-credentials"

# Percent-encode connection fields before Feast reads its SQL registry URL.
MATERIALIZE_COMMAND = """
import os
import sys
from urllib.parse import quote

user = quote(os.environ["DATAMART_USER"], safe="")
password = quote(os.environ["DATAMART_PASSWORD"], safe="")
database = quote(os.environ["DATAMART_DB"], safe="")
host = os.environ["DATAMART_ENDPOINT"]
port = int(os.environ["DATAMART_PORT"])
os.environ["FEAST_REGISTRY_URL"] = f"postgresql://{user}:{password}@{host}:{port}/{database}"
os.execvp("feast", ["feast", "materialize-incremental", sys.argv[1]])
"""


with DAG(
    dag_id="feast_materialization_dag",
    description="Incrementally materialize datamart features into Redis hourly",
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "airflow",
        "depends_on_past": False,
        "retries": 2,
    },
    tags=["feast", "feature-store", "materialization", "kubernetes"],
) as dag:
    materialize_features = KubernetesPodOperator(
        task_id="materialize_features_incrementally",
        name="feast-materialize",
        namespace="orchestrator-ns",
        image=IMAGE,
        cmds=["python", "-c"],
        arguments=[
            MATERIALIZE_COMMAND,
            "{{ data_interval_end | default(macros.datetime.utcnow(), true) }}",
        ],
        env_vars={
            "FEAST_REPO_PATH": "/app/feature_repo",
            "FEAST_PROJECT": "nyc_taxi",
            "FEAST_PROVIDER": "local",
            "FEAST_REGISTRY_TYPE": "sql",
            "FEAST_OFFLINE_STORE_TYPE": os.environ.get("FEAST_OFFLINE_STORE_TYPE", "trino"),
            "FEAST_TRINO_HOST": "trino.computing-ns.svc.cluster.local",
            "FEAST_TRINO_PORT": "8080",
            "FEAST_TRINO_CATALOG": "silver",
            "FEAST_TRINO_USER": "feast",
            "FEAST_TRINO_DATASET": "default",
            "DATAMART_SCHEMA": "public",
            "DATAMART_SSLMODE": "disable",
            "FEAST_ONLINE_STORE_TYPE": "redis",
            "FEAST_ONLINE_STORE": "feast-redis.feature-serving-ns.svc.cluster.local:6379",
            "FEAST_KEY_TTL_SECONDS": "31536000",
        },
        env_from=[
            k8s.V1EnvFromSource(
                secret_ref=k8s.V1SecretEnvSource(name=RUNTIME_SECRET)
            )
        ],
        image_pull_policy="Always",
        image_pull_secrets=[k8s.V1LocalObjectReference(name=PULL_SECRET)],
        get_logs=True,
        do_xcom_push=False,
        on_finish_action="delete_pod",
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "250m", "memory": "512Mi"},
            limits={"cpu": "1", "memory": "2Gi"},
        ),
    )
