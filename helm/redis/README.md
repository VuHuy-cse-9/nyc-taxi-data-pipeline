# Feast Redis Helm chart

This chart deploys one persistent Redis instance as a ClusterIP service. With
release name `feast-redis`, the client endpoint is
`feast-redis.feature-serving-ns.svc.cluster.local:6379`. Redis is not exposed via
Ingress or NodePort.

Install it in the Feast namespace before the Feast APIs:

```bash
helm upgrade --install feast-redis ./helm/redis \
  --namespace feature-serving-ns --create-namespace \
  --wait --timeout 5m
```

The default profile uses the k3d `local-path` StorageClass and an 8Gi PVC. For
shared clusters, enable `auth.enabled` and set `auth.existingSecret` to a
Kubernetes Secret containing the key named by `auth.passwordKey`. This local
profile leaves authentication disabled to match the Feast repository's current
configuration; keep the ClusterIP service private to the cluster.
