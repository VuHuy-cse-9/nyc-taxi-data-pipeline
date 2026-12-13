#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
if [[ "$(kubectl config current-context)" != k3d-data-platform-cluster ]]; then
    printf 'Select the k3d-data-platform-cluster context first.\n' >&2
    exit 1
fi
registry=harbor.code-repository.services.local:5000

case "${1:-}" in
    storage)
        source .env
        : "${MINIO_ACCESS_KEY:?Set MINIO_ACCESS_KEY in .env}"
        : "${MINIO_SECRET_KEY:?Set MINIO_SECRET_KEY in .env}"
        : "${DATAMART_DB:?Set DATAMART_DB in .env}"
        : "${DATAMART_USER:?Set DATAMART_USER in .env}"
        : "${DATAMART_PASSWORD:?Set DATAMART_PASSWORD in .env}"
        : "${METADATA_DB:?Set METADATA_DB in .env}"
        : "${METADATA_USER:?Set METADATA_USER in .env}"
        : "${METADATA_PASSWORD:?Set METADATA_PASSWORD in .env}"
        kubectl -n storage-ns create secret generic minio-root-credentials \
            --from-literal="rootUser=$MINIO_ACCESS_KEY" --from-literal="rootPassword=$MINIO_SECRET_KEY" \
            --dry-run=client -o yaml | kubectl apply --server-side -f -
        helm upgrade --install minio helm/minio -n storage-ns \
            -f helm/minio/values-k3d.yaml --wait --timeout 10m

        kubectl -n storage-ns create secret generic datamart-postgres-auth \
            --from-literal="POSTGRES_DB=$DATAMART_DB" --from-literal="POSTGRES_USER=$DATAMART_USER" \
            --from-literal="POSTGRES_PASSWORD=$DATAMART_PASSWORD" --dry-run=client -o yaml |
            kubectl apply --server-side -f -
        helm upgrade --install datamart helm/postgres -n storage-ns \
            -f helm/postgres/values-k3d.yaml --wait --timeout 10m
        kubectl -n storage-ns exec -i datamart-postgres-0 -- sh -ec \
            'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' \
            < helm/postgres/online_feature.sql

        kubectl -n computing-ns create secret generic hive-metastore-auth \
            --from-literal="METADATA_DB=$METADATA_DB" --from-literal="METADATA_USER=$METADATA_USER" \
            --from-literal="METADATA_PASSWORD=$METADATA_PASSWORD" \
            --from-literal="MINIO_ACCESS_KEY=$MINIO_ACCESS_KEY" --from-literal="MINIO_SECRET_KEY=$MINIO_SECRET_KEY" \
            --dry-run=client -o yaml | kubectl apply --server-side -f -
        helm upgrade --install hive-metastore helm/hive-metastore -n computing-ns \
            -f helm/hive-metastore/values-k3d.yaml --wait --timeout 10m
        ;;
    spark)
        : "${HARBOR_REGISTRY:?Set HARBOR_REGISTRY to the host-side Harbor address}"
        kubectl -n computing-ns wait --for=condition=secrets.infisical.com/LastReconcileStatus \
            infisicalstaticsecret/minio-credentials --timeout=2m
        host_image="$HARBOR_REGISTRY/nyc-data-platform/offline-spark:1.9"
        spark_image=localhost:5000/nyc-data-platform/offline-spark:1.9
        docker pull "$host_image"
        docker tag "$host_image" "$spark_image"
        k3d image import "$spark_image" --cluster data-platform-cluster
        helm upgrade --install spark-operator helm/spark-kubernetes-operator -n computing-ns \
            -f helm/spark-kubernetes-operator/values-k3d.yaml --wait --timeout 5m
        spark_dir=helm/spark-kubernetes-operator
        kubectl apply -f "$spark_dir/spark-metrics-configmap.yaml" \
            -f "$spark_dir/spark-cluster.yaml" -f "$spark_dir/spark-connect.yaml" \
            -f "$spark_dir/spark-connect-service.yaml" -f "$spark_dir/spark-metrics-network-policy.yaml" \
            -f "$spark_dir/spark-internal-traffic-network-policy.yaml"
        kubectl get sparkclusters,sparkapplications,pods -n computing-ns
        ;;
    airflow)
        for secret in airflow-minio-credentials airflow-datamart-credentials harbor-image-pull; do
            kubectl -n orchestrator-ns get secret "$secret" -o name
        done
        if [[ -z "$(kubectl -n orchestrator-ns get secret airflow-runtime-secrets --ignore-not-found -o name)" ]]; then
            airflow_db_password="$(openssl rand -hex 24)"
            airflow_admin_password="$(openssl rand -hex 24)"
            kubectl -n orchestrator-ns create secret generic airflow-runtime-secrets \
                --from-literal=airflow-admin-username=airflow \
                --from-literal="airflow-admin-password=$airflow_admin_password" \
                --from-literal="airflow-db-password=$airflow_db_password" \
                --from-literal="postgres-password=$(openssl rand -hex 24)" \
                --from-literal="connection=postgresql://airflow:$airflow_db_password@airflow-postgresql.orchestrator-ns.svc.cluster.local:5432/airflow" \
                --from-literal="fernet-key=$(openssl rand -base64 32 | tr '/+' '_-')" \
                --from-literal="api-secret-key=$(openssl rand -hex 32)" \
                --from-literal="jwt-secret=$(openssl rand -hex 32)"
        fi
        kubectl -n orchestrator-ns create configmap airflow-registry-config \
            --from-literal="HARBOR_REGISTRY=$registry" --dry-run=client -o yaml | kubectl apply -f -
        helm upgrade --install airflow helm/airflow -n orchestrator-ns \
            -f helm/airflow/values-k3d.yaml --wait --timeout 15m
        kubectl -n orchestrator-ns exec deploy/airflow-scheduler -- airflow variables set \
            BATCH_PROCESSOR_IMAGE "$registry/nyc-data-platform/offline-batch-processor:${BATCH_TAG:-setup-1}"
        kubectl -n orchestrator-ns exec deploy/airflow-scheduler -- airflow variables set \
            SPARK_REMOTE sc://spark-connect.computing-ns.svc.cluster.local:15002
        kubectl -n orchestrator-ns exec deploy/airflow-scheduler -- airflow variables set \
            DASHBOARD_TABLE public.team_a_monitoring_dashboard
        ;;
    dags)
        # Seed an empty DAG PVC from the committed checkout until Jenkins owns publishing.
        revision="$(git rev-parse HEAD)"
        dags_path=src/offline_pipeline/orchestrator/dags/kubernetes
        git archive "$revision" "$dags_path" |
            kubectl -n orchestrator-ns exec -i deploy/airflow-dag-processor -- sh -eu -c '
                cd /opt/airflow/dags
                if [ -e current ] || [ -L current ]; then
                    printf "A DAG release is already active. Use Jenkins for subsequent publishes.\n" >&2
                    exit 1
                fi
                mkdir -p releases
                staging=$(mktemp -d "releases/.bootstrap-XXXXXX")
                trap '\''rm -rf -- "$staging"'\'' EXIT
                tar -xf - --strip-components=5 -C "$staging"
                python -m compileall -q -b "$staging"
                find "$staging" -name "*.pyc" -delete
                if [ ! -d "releases/$1" ]; then
                    mv "$staging" "releases/$1"
                fi
                ln -s "releases/$1" current
                readlink current
            ' sh "$revision"
        ;;
    *)
        printf 'Usage: %s {storage|spark|airflow|dags}\n' "$0" >&2
        exit 2
        ;;
esac
