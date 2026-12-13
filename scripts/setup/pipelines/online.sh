#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
if [[ "$(kubectl config current-context)" != k3d-data-platform-cluster ]]; then
    printf 'Select the k3d-data-platform-cluster context first.\n' >&2
    exit 1
fi

case "${1:-}" in
    messaging)
        namespace=message-queue-ns
        kubectl -n "$namespace" wait --for=condition=secrets.infisical.com/LastReconcileStatus \
            infisicalstaticsecret/datamart-credentials --timeout=2m
        kubectl -n "$namespace" get secret harbor-image-pull connect-datamart-credentials -o name

        helm repo add confluentinc https://packages.confluent.io/helm
        helm repo add debezium https://charts.debezium.io
        helm repo update confluentinc debezium
        helm upgrade --install confluent-operator confluentinc/confluent-for-kubernetes \
            --version 0.2038.1 -n "$namespace" --set-string imagePullSecretRef= --wait --timeout 10m
        kubectl apply -f helm/confluent/platform.yaml
        kubectl -n "$namespace" wait --for=condition=platform.confluent.io/cluster-ready \
            kafka/kafka schemaregistry/schemaregistry connect/connect --timeout=15m
        kubectl apply -f helm/confluent/topics.yaml -f helm/debezium/topics.yaml \
            -f helm/confluent/ingress.yaml -f helm/confluent/debezium-ui.yaml
        kubectl -n "$namespace" wait --for=condition=platform.confluent.io/app-ready \
            kafkatopics --all --timeout=5m

        helm upgrade --install debezium-operator debezium/debezium-operator --version 3.7.1 \
            -n "$namespace" -f helm/debezium/operator-values.yaml --wait --timeout 5m
        kubectl apply -f helm/debezium/operator-resources.yaml -f helm/debezium/connect-and-ingress.yaml
        kubectl -n "$namespace" rollout status deploy/debezium-connect --timeout=5m
        ;;
    flink)
        helm upgrade --install taxi-streaming helm/flink-operator -n computing-ns \
            --set-string "flink.image=harbor.code-repository.services.local:5000/nyc-data-platform/online-flink-k8s:${FLINK_TAG:-1.2}" \
            --wait --timeout 10m
        kubectl get flinkdeployments,pods -n computing-ns
        ;;
    sources)
        for dataset in datasets/green_taxi/green_tripdata_2025-11.parquet \
            datasets/yellow_taxi/yellow_tripdata_2025-11.parquet datasets/fhvhv/fhv_tripdata_2025-11.parquet; do
            if [[ ! -s "$dataset" ]]; then
                printf 'Missing generator input %s. Run scripts/setup/images/fetch-online-inputs.sh datasets.\n' "$dataset" >&2
                exit 1
            fi
        done
        if ! docker network inspect doan_nyc_network >/dev/null 2>&1; then
            docker network create doan_nyc_network
        fi
        docker compose --project-directory . -f local/docker-compose.source.yaml up -d --build
        docker compose --project-directory . -f local/docker-compose.source.yaml ps -a
        ;;
    *)
        printf 'Usage: %s {messaging|flink|sources}\n' "$0" >&2
        exit 2
        ;;
esac
