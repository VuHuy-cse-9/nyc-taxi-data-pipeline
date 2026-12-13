# Spark MinIO credentials from Infisical

Spark's driver and executor already read `minio-root-credentials` in the
`spark` namespace, using `rootUser` and `rootPassword`. This Infisical resource
maps `minio_access_key` and `minio_secret_key` from the `lakehouse` project's
Development environment (`dev`) at `/` into those Kubernetes Secret keys.
The same resource maps `minio_endpoint` to `endpoint`. Set that value to a
bare host and port. The Spark Connect S3A configuration adds `http://`.

Install [Infisical and its Secrets Operator on k3d](../README-k3d.md) if
they are not running yet. The operator must watch the `spark` namespace.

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
kubectl get infisicalconnection,infisicalauth,infisicalstaticsecret -n spark
kubectl get secret minio-root-credentials -n spark -o json \
  | python3 -c 'import json,sys; print("\\n".join(json.load(sys.stdin)["data"].keys()))'
```

The Infisical operator will write the target Secret after successful auth. The
Spark workers, drivers, and executors receive the values as environment variables when their pods start.
Relaunch active Spark applications that need to pick up changed values.
