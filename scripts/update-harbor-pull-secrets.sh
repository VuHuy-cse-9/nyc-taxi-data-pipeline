#!/usr/bin/env bash
set -Eeuo pipefail

: "${HARBOR_REGISTRY:?Load HARBOR_REGISTRY from .env before running this script}"
HARBOR_PULL_REGISTRY="${HARBOR_K3D_REGISTRY:-${HARBOR_PULL_REGISTRY:-${HARBOR_REGISTRY}}}"

SOURCE_NAMESPACE="${HARBOR_PULL_SECRET_SOURCE_NAMESPACE:-jenkins}"
TARGET_NAMESPACES=(orchestrator-ns message-queue-ns computing-ns feature-serving-ns jenkins)

for namespace in "${TARGET_NAMESPACES[@]}"; do
    kubectl get secret harbor-image-pull -n "${SOURCE_NAMESPACE}" -o json |
        python3 -c '
import base64
import json
import sys

registry, namespace = sys.argv[1:]
secret = json.load(sys.stdin)
encoded = secret.get("data", {}).get(".dockerconfigjson")
if not encoded:
    raise SystemExit("Source Secret has no .dockerconfigjson data")
config = json.loads(base64.b64decode(encoded))
auths = config.setdefault("auths", {})
if not auths:
    raise SystemExit("Source Secret has no registry auth entries")
if registry not in auths:
    prior = next((value for key, value in auths.items() if key != "https://index.docker.io/v1/"), None)
    if prior is None:
        raise SystemExit("Could not find a Harbor auth entry to copy")
    auths[registry] = prior
secret["metadata"] = {"name": "harbor-image-pull", "namespace": namespace}
secret["data"][".dockerconfigjson"] = base64.b64encode(json.dumps(config).encode()).decode()
print(json.dumps(secret))
' "${HARBOR_PULL_REGISTRY}" "${namespace}" |
        kubectl apply -f -
done
