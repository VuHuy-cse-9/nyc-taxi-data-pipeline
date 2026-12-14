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

namespaces=(computing-ns orchestrator-ns message-queue-ns feature-serving-ns dashboard-ns jenkins)
# Bootstrap Universal Auth in each namespace before the operator can sync it.
bash helm/infisical/configure-universal-auth.sh "${namespaces[0]}" harbor-infisical-auth
for namespace in "${namespaces[@]:1}"; do
    kubectl -n "${namespaces[0]}" get secret harbor-infisical-auth -o json |
        python3 -c '
import json, sys
secret = json.load(sys.stdin)
secret["metadata"] = {"name": secret["metadata"]["name"], "namespace": sys.argv[1]}
json.dump(secret, sys.stdout)
' "$namespace" |
        kubectl apply --server-side --field-manager=infisical-universal-auth -f -
done

for namespace in "${namespaces[@]}"; do
    kubectl apply -f - <<YAML
apiVersion: secrets.infisical.com/v1beta1
kind: InfisicalConnection
metadata:
  name: harbor
  namespace: $namespace
spec:
  address: http://infisical-infisical.secret-management.svc.cluster.local:8080/api
---
apiVersion: secrets.infisical.com/v1beta1
kind: InfisicalAuth
metadata:
  name: harbor
  namespace: $namespace
spec:
  infisicalConnectionRef:
    name: harbor
    namespace: $namespace
  method: universal
  universal:
    clientIdRef:
      name: harbor-infisical-auth
      namespace: $namespace
      key: clientId
    clientSecretRef:
      name: harbor-infisical-auth
      namespace: $namespace
      key: clientSecret
---
apiVersion: secrets.infisical.com/v1beta1
kind: InfisicalStaticSecret
metadata:
  name: harbor-image-pull
  namespace: $namespace
spec:
  infisicalAuthRef:
    name: harbor
    namespace: $namespace
  sources:
    - projectSlug: $INFISICAL_PROJECT_SLUG
      environmentSlug: dev
      secretPath: /registry
  syncOptions:
    refreshInterval: 1m
  targets:
    - name: harbor-image-pull
      namespace: $namespace
      kind: Secret
      creationPolicy: Owner
      secretType: kubernetes.io/dockerconfigjson
      template:
        engineVersion: v1
        data:
          .dockerconfigjson: '{{ .HARBOR_DOCKER_CONFIG_JSON.Value }}'
YAML
done
for namespace in "${namespaces[@]}"; do
    kubectl -n "$namespace" wait --for=condition=secrets.infisical.com/LastReconcileStatus         infisicalstaticsecret/harbor-image-pull --timeout=2m
    kubectl -n "$namespace" get secret harbor-image-pull
done
