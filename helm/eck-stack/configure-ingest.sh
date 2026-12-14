#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
NAMESPACE="${ELK_NAMESPACE:-logging}"
KUBECTL_ARGS=(--namespace "$NAMESPACE")
if [[ -n "${KUBE_CONTEXT:-}" ]]; then
  KUBECTL_ARGS+=(--context "$KUBE_CONTEXT")
fi

kubectl "${KUBECTL_ARGS[@]}" wait --for=create pod/elasticsearch-es-default-0 --timeout=5m
kubectl "${KUBECTL_ARGS[@]}" wait --for=condition=Ready pod/elasticsearch-es-default-0 --timeout=5m

{
  kubectl "${KUBECTL_ARGS[@]}" get secret elasticsearch-es-elastic-user \
    -o go-template='{{.data.elastic | base64decode}}{{"\n"}}'
  cat "$SCRIPT_DIR/kubernetes-logs-pipeline.json"
} | kubectl "${KUBECTL_ARGS[@]}" exec -i elasticsearch-es-default-0 -c elasticsearch -- bash -ec '
  IFS= read -r password
  test -n "$password"
  curl --silent --show-error --fail-with-body --max-time 20 \
    --cacert /usr/share/elasticsearch/config/http-certs/ca.crt \
    --config <(printf "user = \"elastic:%s\"\n" "$password") \
    --request PUT --header "Content-Type: application/json" --data-binary @- \
    "https://elasticsearch-es-http.${1}.svc:9200/_ingest/pipeline/kubernetes-container-logs"
' bash "$NAMESPACE"
printf '\n'
