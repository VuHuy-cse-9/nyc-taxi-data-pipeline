# Feast API deployment guide

This local chart deploys Feast online and offline API services. Read `README.md`
for service ports, ingress hosts, and the required backing services.

The chart is not in the active Helm releases on the local cluster. It does not
create the Feast registry, Redis online store, or datamart PostgreSQL; ensure
those are running and reachable from Kubernetes before deploying.

## Configure and deploy

Use context `k3d-data-platform-cluster`, namespace `feature-store`, the Harbor
endpoint `192.168.2.21:5000`, and the existing `nginx` IngressClass. Set the
Harbor image, ingress hosts, Feast registry, online store, and datamart settings
in `values.yaml` or a separate untracked override. For the local k3d mapping,
use `feast-online.localhost` and `feast-offline.localhost`; the host port is
8080. In-cluster API ports are 6566 (online) and 8815 (offline).
Provide passwords through Kubernetes Secrets (`envFrom`), not Helm values.
Ensure Redis, registry storage, datamart, and image-pull credentials are
reachable before starting the pods.

```bash
kubectl config current-context
kubectl get ingressclass nginx
helm upgrade --install feast-api ./helm/feast-api \
  --namespace feature-store --create-namespace \
  -f helm/feast-api/values.yaml \
  --set image.repository=192.168.2.21:5000/nyc-data-platform/feast-feature-server \
  --set image.tag=VERSION \
  --set ingress.className=nginx \
  --set ingress.online.host=feast-online.localhost \
  --set ingress.offline.host=feast-offline.localhost \
  --wait --timeout 10m
```

Create `harbor-image-pull` and the referenced runtime Secrets in `feature-store`
before applying the release. Use the real Harbor tag and any additional
environment settings required by the installed Feast registry and stores.

## Inspect

```bash
kubectl get pods,svc,ingress -n feature-store
helm lint helm/feast-api
helm template feast-api helm/feast-api -n feature-store -f helm/feast-api/values.yaml
```

Do not assume readiness proves backing services work; check API health and
connectivity to the online store and datamart separately.
