#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
: "${HARBOR_REGISTRY:?Set HARBOR_REGISTRY to the host-side Harbor address, without http://}"
project="$HARBOR_REGISTRY/nyc-data-platform"

build_and_push() {
    local dockerfile=$1 image="$project/$2" build_context=${3:-.}
    docker build --file "$dockerfile" --tag "$image" "$build_context"
    docker push "$image"
}

case "${1:-}" in
    offline)
        build_and_push src/offline_pipeline/batch_engine/Dockerfile "offline-batch-processor:${BATCH_TAG:-setup-1}"
        build_and_push src/offline_pipeline/batch_engine/spark/Dockerfile offline-spark:1.9
        docker pull starburstdata/hive:3.1.3-e.15
        docker tag starburstdata/hive:3.1.3-e.15 "$project/hive-metastore:3.1.3-e.15"
        docker push "$project/hive-metastore:3.1.3-e.15"
        ;;
    online)
        build_and_push helm/confluent/Dockerfile.kafka-connect-jdbc nyc-taxi-cp-server-connect:7.9.2-jdbc
        build_and_push src/online_pipeline/stream_engine/Dockerfile.kubernetes "online-flink-k8s:${FLINK_TAG:-1.2}"
        ;;
    serving)
        build_and_push helm/superset/Dockerfile nyc-taxi-superset:6.0.0
        build_and_push src/development/feature_store/Dockerfile development-feature-store:dev
        ;;
    jenkins)
        build_and_push src/jenkins/k8s-agent/Dockerfile jenkins-k8s-agent:2.590-helm src/jenkins/k8s-agent
        ;;
    *)
        printf 'Usage: %s {offline|online|serving|jenkins}\n' "$0" >&2
        exit 2
        ;;
esac
