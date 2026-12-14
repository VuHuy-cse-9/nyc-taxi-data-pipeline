# Spark MinIO credentials from Infisical

Spark's driver and executor already read `minio-root-credentials` in the
`computing-ns` namespace, using `rootUser` and `rootPassword`. This Infisical resource
maps `minio_access_key` and `minio_secret_key` from the `lakehouse` project's
Development environment (`dev`) at `/` into those Kubernetes Secret keys.
The target Secret also carries the in-cluster MinIO endpoint
`minio.storage-ns.svc.cluster.local:9000`. Spark Connect adds `http://` in its S3A configuration.

Install [Infisical and its Secrets Operator on k3d](../README-k3d.md) if
they are not running yet. The operator must watch the `computing-ns` namespace.

Create a dedicated machine identity in Infisical with Universal Auth and read
access to the `lakehouse` project's Development environment and `/` path.
The manifest uses project slug `data-platform-storage-vs-z0` and environment slug `dev`.
If you use a different Infisical project, use the slugs shown in its settings.
Then save its client credentials in the Spark namespace and apply the resources:

```bash
./helm/infisical/spark/configure-auth.sh
kubectl apply -f helm/infisical/spark/infisical-resources.yaml
```

Do not send or commit the machine identity secret. Check sync and key names
without displaying values:

```bash
kubectl get infisicalconnection,infisicalauth,infisicalstaticsecret -n computing-ns
kubectl get secret minio-root-credentials -n computing-ns -o json \
  | python3 -c 'import json,sys; print("\\n".join(json.load(sys.stdin)["data"].keys()))'
```

The Infisical operator will write the target Secret after successful auth. The
Spark workers, drivers, and executors receive the values as environment variables when their pods start.
Relaunch active Spark applications that need to pick up changed values.
