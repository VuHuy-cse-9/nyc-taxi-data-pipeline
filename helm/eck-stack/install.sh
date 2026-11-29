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
    beats.beat.k8s.elastic.co \
    logstashes.logstash.k8s.elastic.co >/dev/null
else
  printf 'INSTALL_ECK_OPERATOR must be either true or false.\n' >&2
  exit 1
fi

printf 'Installing/upgrading Elasticsearch, Kibana, Filebeat, and Logstash in namespace %s...\n' "$NAMESPACE"
helm "${HELM_CONTEXT_ARGS[@]}" upgrade --install "$RELEASE" \
  "$SCRIPT_DIR" \
  --namespace "$NAMESPACE" \
  --create-namespace \
  --values "$SCRIPT_DIR/values-logging.yaml" \
  --wait \
  --timeout 30m

printf '\nElastic Stack Helm releases are installed. Check reconciliation with:\n'
printf '  kubectl --namespace %s get elasticsearch,kibana,beats,logstash\n' "$NAMESPACE"
printf '\nKibana ingress URL: http://kibana.localhost:8080\n'
printf 'Port-forward fallback: kubectl --namespace %s port-forward service/%s-eck-kibana-kb-http 5601:5601\n' "$NAMESPACE" "$RELEASE"
printf 'The initial password is in secret elasticsearch-es-elastic-user.\n'
