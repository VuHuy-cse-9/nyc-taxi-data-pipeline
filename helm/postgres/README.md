# Datamart PostgreSQL

This is the upstream `postgres/postgres` chart, vendored at chart version
`0.1.1` from the Artifact Hub package at
<https://artifacthub.io/packages/helm/postgres/postgres>. The local chart adds
Secret-backed environment variables and PostgreSQL health probes.

`values-k3d.yaml` configures one PostgreSQL 17 instance with a `local-path`
10 GiB PVC. Its runtime credentials come from the `datamart-postgres-auth`
Secret in the `data-platform` namespace. Keep the local Secret manifest out of
Git; `.gitignore` excludes `datamart-postgres-secret.yaml`.

The service is `datamart-postgres.data-platform.svc.cluster.local:5432`.

Install or update it with:

```bash
helm repo add postgres https://raw.githubusercontent.com/hansehe/postgres-helm/master/helm/charts/postgres
helm pull postgres/postgres --version 0.1.1 --untar --untardir helm
kubectl create namespace data-platform --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f helm/postgres/datamart-postgres-secret.yaml
helm upgrade --install datamart helm/postgres -n data-platform -f helm/postgres/values-k3d.yaml --wait
```

The chart is vendored so the local Secret-backed environment and probe changes
are reproducible. Do not overwrite the vendored directory with `helm pull`
without reapplying those local template changes.

Spark Connect and the datamart are Kubernetes Services. Configure batch jobs
with `sc://spark-connect.spark.svc.cluster.local:15002` and
`datamart-postgres.data-platform.svc.cluster.local:5432`. MinIO is installed in
the `storage-lakehouse` namespace; Kubernetes workloads should use its Service
DNS name.
