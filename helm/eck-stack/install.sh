#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
HELM_DIR="$(dirname -- "$SCRIPT_DIR")"

NAMESPACE="${ELK_NAMESPACE:-logging}"
OPERATOR_NAMESPACE="${ECK_OPERATOR_NAMESPACE:-elastic-system}"
RELEASE="${ELK_RELEASE_NAME:-elk-stack}"
OPERATOR_RELEASE="${ECK_OPERATOR_RELEASE_NAME:-elastic-operator}"
KUBE_CONTEXT="${KUBE_CONTEXT:-}"
INSTALL_ECK_OPERATOR="${INSTALL_ECK_OPERATOR:-true}"

require_command() {
  command -v "$1" >/dev/null 2>&1 || {
    printf 'Required command not found: %s\n' "$1" >&2
    exit 1
  }
}

require_command helm
require_command kubectl

HELM_CONTEXT_ARGS=()
KUBECTL_CONTEXT_ARGS=()
if [[ -n "$KUBE_CONTEXT" ]]; then
  HELM_CONTEXT_ARGS+=(--kube-context "$KUBE_CONTEXT")
  KUBECTL_CONTEXT_ARGS+=(--context "$KUBE_CONTEXT")
fi

kubectl "${KUBECTL_CONTEXT_ARGS[@]}" cluster-info >/dev/null

if [[ "$INSTALL_ECK_OPERATOR" == "true" ]]; then
  printf 'Installing/upgrading ECK operator in namespace %s...\n' "$OPERATOR_NAMESPACE"
  helm "${HELM_CONTEXT_ARGS[@]}" upgrade --install "$OPERATOR_RELEASE" \
    "$HELM_DIR/eck-operator" \
    --namespace "$OPERATOR_NAMESPACE" \
    --create-namespace \
    --wait \
    --timeout 10m

  printf 'Waiting for ECK operator...\n'
  kubectl "${KUBECTL_CONTEXT_ARGS[@]}" \
    --namespace "$OPERATOR_NAMESPACE" \
    rollout status statefulset/elastic-operator \
    --timeout=10m
elif [[ "$INSTALL_ECK_OPERATOR" == "false" ]]; then
  printf 'Using the existing ECK operator; checking required CRDs...\n'
  kubectl "${KUBECTL_CONTEXT_ARGS[@]}" get crd \
    elasticsearches.elasticsearch.k8s.elastic.co \
    kibanas.kibana.k8s.elastic.co \
    beats.beat.k8s.elastic.co >/dev/null
else
  printf 'INSTALL_ECK_OPERATOR must be either true or false.\n' >&2
  exit 1
fi

STACK_ARGS=("$RELEASE" "$SCRIPT_DIR" --namespace "$NAMESPACE" --create-namespace
  --values "$SCRIPT_DIR/values-logging.yaml" --wait --timeout 30m)
# ECK also updates Beat pod templates. Use Helm's client-side merge on Helm 4
# to avoid server-side field ownership conflicts with the operator.
if [[ "$(helm version --template '{{.Version}}')" == v4.* ]]; then
  STACK_ARGS+=(--server-side=false)
fi

# Bring up Elasticsearch first on a new installation so Filebeat never publishes
# to a pipeline that has not been installed yet.
elasticsearch="$(kubectl "${KUBECTL_CONTEXT_ARGS[@]}" --namespace "$NAMESPACE" \
  get elasticsearch elasticsearch --ignore-not-found -o name)"
if [[ -z "$elasticsearch" ]]; then
  helm "${HELM_CONTEXT_ARGS[@]}" upgrade --install "${STACK_ARGS[@]}" --set eck-beats.enabled=false
fi

ELK_NAMESPACE="$NAMESPACE" KUBE_CONTEXT="$KUBE_CONTEXT" bash "$SCRIPT_DIR/configure-ingest.sh"

printf 'Installing/upgrading Elasticsearch, Kibana, and Filebeat in namespace %s...\n' "$NAMESPACE"
helm "${HELM_CONTEXT_ARGS[@]}" upgrade --install "${STACK_ARGS[@]}"

printf '\nElastic Stack Helm releases are installed. Check reconciliation with:\n'
printf '  kubectl --namespace %s get elasticsearch,kibana,beats\n' "$NAMESPACE"
printf '\nKibana ingress URL: http://kibana.localhost:8080\n'
printf 'Port-forward fallback: kubectl --namespace %s port-forward service/%s-eck-kibana-kb-http 5601:5601\n' "$NAMESPACE" "$RELEASE"
printf 'The initial password is in secret elasticsearch-es-elastic-user.\n'
