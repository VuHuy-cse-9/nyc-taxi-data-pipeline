#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
: "${INFISICAL_PROJECT_SLUG:?Set INFISICAL_PROJECT_SLUG to the slug of the Infisical project}"
if [[ ! "$INFISICAL_PROJECT_SLUG" =~ ^[a-z0-9][a-z0-9-]*$ ]]; then
    printf 'Invalid Infisical project slug.\n' >&2
    exit 2
fi
if [[ "$(kubectl config current-context)" != k3d-data-platform-cluster ]]; then
    printf 'Select the k3d-data-platform-cluster context first.\n' >&2
    exit 1
fi

service=${1:-}
files=(infisical-resources.yaml)
case "$service" in
    spark)
        namespace=computing-ns
        auth_secret=infisical-minio-auth
        syncs=(minio-credentials)
        ;;
    airflow)
        namespace=orchestrator-ns
        auth_secret=airflow-infisical-auth
        files+=(datamart-resources.yaml)
        syncs=(minio-credentials datamart-credentials)
        ;;
    kafka-connect)
        namespace=message-queue-ns
        auth_secret=connect-infisical-auth
        files+=(datamart-resources.yaml)
        syncs=(datamart-credentials)
        ;;
    trino)
        namespace=computing-ns
        auth_secret=trino-infisical-auth
        files+=(minio-endpoint.yaml)
        syncs=(datamart-credentials minio-endpoint)
        ;;
    *)
        printf 'Usage: %s {spark|airflow|kafka-connect|trino}\n' "$0" >&2
        exit 2
        ;;
esac

bash helm/infisical/configure-universal-auth.sh "$namespace" "$auth_secret"
for file in "${files[@]}"; do
    sed "s/projectSlug: data-platform-storage-vs-z0/projectSlug: $INFISICAL_PROJECT_SLUG/" \
        "helm/infisical/$service/$file" | kubectl apply -f -
done
for sync in "${syncs[@]}"; do
    kubectl -n "$namespace" wait --for=condition=secrets.infisical.com/LastReconcileStatus \
        "infisicalstaticsecret/$sync" --timeout=2m
done
