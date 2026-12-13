# Redis Chart Guidelines

## Scope

This chart deploys a single Redis instance for the Feast online feature store.
It creates a persistent StatefulSet, a ClusterIP client Service, and a
headless governing Service. It does not create an Ingress or NodePort.

## Configuration

- Keep Redis reachable as `feast-redis:6379` within the `feature-store`
  namespace when installed with release name `feast-redis`.
- Keep AOF persistence enabled and store `/data` on the configured PVC for the
  local k3d profile.
- Keep authentication configurable through an existing Kubernetes Secret;
  never commit passwords in chart values.
- Redis is a single-node local deployment, not an HA or backup solution.

## Validation

From the repository root:

```bash
helm lint helm/redis
helm template feast-redis helm/redis --namespace feature-serving-ns
```

When changing ports or labels, verify both Services select the StatefulSet pod
and that Feast's `FEAST_ONLINE_STORE` still points to the client Service.
