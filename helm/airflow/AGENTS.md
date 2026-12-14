# Airflow on the local k3d cluster

Use this directory for the Kubernetes Airflow release. The upstream chart is
pinned at 1.19.0 / Airflow 3.1.7; local overrides are in `values-k3d.yaml` and
the cluster-specific workflow is in `README-k3d.md`.

## Local target and access

- Context: `k3d-data-platform-cluster`; namespace/release: `airflow`.
- Executor: `KubernetesExecutor`; metadata PostgreSQL uses an 8Gi `local-path`
  PVC. This is single-node development storage.
- Ingress: class `nginx`, host `airflow.localhost`, URL
  `http://airflow.localhost:8080`.
- Task pods need `harbor-image-pull` in `airflow` and Airflow Variables for
  Harbor image, Spark Connect, Hive Metastore, and datamart settings. MinIO
  credentials come from the Infisical-synced `airflow-minio-credentials` Secret.
  Use `HARBOR_K3D_REGISTRY` from the root `.env` for Harbor image references
  and the registry key in the pull Secret. Compose service DNS is unavailable
  to Kubernetes pods.

## Deploy and inspect

Use `values-k3d.yaml` as described in `README-k3d.md`; keep real passwords out
of tracked files. DAG files are delivered to the chart-managed DAG PVC by the
Jenkins sync flow in `DAG_SYNC.md`. From the repository root:

```bash
kubectl config current-context
kubectl get storageclass local-path
kubectl get ingressclass nginx
helm upgrade --install airflow helm/airflow -n orchestrator-ns --create-namespace \
  -f helm/airflow/values-k3d.yaml --wait --timeout 15m
kubectl get pods,ingress,pvc -n orchestrator-ns
```

Do not install another ingress controller or replace the upstream chart with
an unpinned version. For chart and DAG details, follow `README-k3d.md`.
