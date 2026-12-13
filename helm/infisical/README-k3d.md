# Infisical on k3d

This directory contains Infisical's upstream `infisical-standalone` chart,
pinned at chart `1.12.16` / application `v0.167.26`. The local override uses
the shared `nginx` ingress and `local-path` persistent volumes. Bootstrap,
PostgreSQL, and Redis passwords are generated into Kubernetes Secrets by the
installer rather than stored in chart values.

Create the namespaces watched by the operator, then deploy Infisical and its operator:

```bash
kubectl create namespace monitoring --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace spark --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace trino --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace airflow --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace confluent --dry-run=client -o yaml | kubectl apply -f -
./helm/infisical/install-k3d.sh secret-management
./helm/infisical-secrets-operator/install-k3d.sh secret-management
```

The application is available at `http://infisical.localhost:8080`. Complete the
initial owner signup at `/admin/signup`; the setup token is held in the
`INSTANCE_SETUP_TOKEN` key of `secret-management/infisical-runtime`. The
encryption and database secrets are also in that namespace. Back them up
securely before relying on Infisical as the only source for application
credentials. PostgreSQL and Redis data use node-local PVCs.

To retrieve the one-time setup token locally without putting it in Git:

```bash
kubectl get secret infisical-runtime -n secret-management \
  -o jsonpath='{.data.INSTANCE_SETUP_TOKEN}' | base64 --decode
```

The secrets operator runs in `secret-management` and is configured to watch
the `monitoring`, `spark`, `trino`, `airflow`, and `confluent` namespaces. Its current API uses
`InfisicalConnection`, `InfisicalAuth`, and `InfisicalStaticSecret` resources.
The Spark MinIO credential sync is described in
[`spark/README.md`](spark/README.md). It requires a separate machine identity
for the `lakehouse` project.

Trino and Airflow also declare their source project, environment, and path in
their own `infisical-resources.yaml` files. Run
`./helm/infisical/trino/configure-auth.sh` for Trino or
`./helm/infisical/airflow/configure-auth.sh` for Airflow. Both scripts use the
same Universal Auth helper to store each app's credentials in its own namespace.
See the [Trino guide](../trino/README.md) and [Airflow guide](../airflow/README-k3d.md)
for the required keys and rollout steps.
