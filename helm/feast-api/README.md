# Feast API Helm chart

This chart deploys the Feast online API (`feast serve`, port 6566) and offline
API (`feast serve_offline`, port 8815) from the same image. It creates a
ClusterIP Service per API and an Ingress with a separate host for each.
Online API Prometheus metrics are enabled by default on port 8000 at
`/metrics`. The online Service exposes this named `metrics` port. Pod scrape
annotations are included for annotation-based Prometheus discovery.

For Prometheus Operator installations, set
`metrics.serviceMonitor.enabled=true` to create a ServiceMonitor (requires the
Prometheus Operator CRD). Add any labels required by your Prometheus selector
under `metrics.serviceMonitor.additionalLabels`.

## Configure and install

Set `image.repository` and `image.tag` to the image in your Harbor project.
If Harbor requires authentication, create an image pull secret in the target
namespace and list it under `imagePullSecrets`. Set `FEAST_REGISTRY_URL` and
`DATAMART_DB` / `DATAMART_USER` in `env`; provide `DATAMART_PASSWORD` through
`envFrom` using a Kubernetes Secret. Configure `FEAST_ONLINE_STORE` to the
Redis service reachable from the cluster. The registry, Redis, and datamart
must already be available to the pods.

Set `ingress.className` to the installed controller's ingress class and set
the online and offline hosts to DNS names that resolve to the controller:

```bash
helm upgrade --install feast-api ./helm/feast-api \
  --namespace feature-store --create-namespace \
  --set image.repository=harbor.example.com/feature-store/feast-feature-server \
  --set image.tag=latest \
  --set ingress.className=nginx
```

The default ingress hosts are `feast-online.localhost.com` and
`feast-offline.localhost.com`. Override them when installing if your DNS names
differ.

In-cluster clients can use the Services directly:

- Online: `http://feast-api-online.feature-store.svc.cluster.local:6566`
- Offline: `feast-api-offline.feature-store.svc.cluster.local:8815`

Ingress hosts route to the same backends for clients outside the cluster.
For SDK clients, use the full `http://` URL for the online server and the
offline host and port in the Feast remote offline-store configuration.
