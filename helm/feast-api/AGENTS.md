# Feast API deployment guide

This local chart deploys Feast online and offline API services. Read `README.md`
for service ports, ingress hosts, and the required backing services.

The chart does not create the Feast registry or datamart PostgreSQL. The local
k3d profile deploys Redis separately with `helm/redis`. Ensure PostgreSQL,
Redis, the runtime Secret, and the Harbor pull Secret are ready before
upgrading the Feast release.

## Configure and deploy

Use context `k3d-data-platform-cluster`, namespace `feature-serving-ns`, the Harbor
endpoint `harbor.code-repository.services.local:5000`, and the existing `nginx` IngressClass. Configure
the local profile in `values-k3d.yaml`. For local ingress, use
`feast-online.localhost.com` and `feast-offline.localhost.com`; the host port
is 8080. In-cluster API ports are 6566 (online) and 8815 (offline).
Provide passwords through Kubernetes Secrets (`envFrom`), not Helm values.
The optional pre-upgrade hook runs `feast apply` using the same image and
runtime Secret before rolling out the API pods.

```bash
kubectl config current-context
kubectl get ingressclass nginx
helm upgrade --install feast-api ./helm/feast-api \
  --namespace feature-serving-ns --create-namespace \
  -f helm/feast-api/values-k3d.yaml \
  --wait --timeout 10m
```

Create `harbor-image-pull` and `feast-runtime-credentials` in `feature-store`
before applying the release. The runtime Secret contains `FEAST_REGISTRY_URL`,
`DATAMART_DB`, `DATAMART_USER`, and `DATAMART_PASSWORD`.

## Inspect

```bash
kubectl get pods,svc,ingress -n feature-serving-ns
helm lint helm/feast-api
helm template feast-api helm/feast-api -n feature-serving-ns -f helm/feast-api/values.yaml
```

Do not assume readiness proves backing services work; check API health and
connectivity to the online store and datamart separately.
