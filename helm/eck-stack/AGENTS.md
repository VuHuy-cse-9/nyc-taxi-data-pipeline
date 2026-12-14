# Elastic logging stack on k3d

This chart configures the ECK-managed Elasticsearch, Kibana, and Filebeat
deployment. Keep deployment settings in `values-logging.yaml` and local templates;
the ECK operator and its CRDs live in `../eck-operator`.

## Local target

- Context: `k3d-data-platform-cluster`; release/namespace: `elk-stack` / `logging`.
- ECK operator: `elastic-operator` in `elastic-system`, version 3.5.0.
- Elasticsearch uses one `local-path` PVC and is not highly available.
- Kibana ingress: class `nginx`, `http://kibana.localhost:8080`.
- Filebeat reads container stdout/stderr logs from all namespaces and sends
  them directly to Elasticsearch in `kubernetes-logs-YYYY.MM.dd` indices.
  The installer configures the `kubernetes-container-logs` ingest pipeline first.

## Deploy and verify

From the repository root, use the script so operator readiness precedes ECK
custom resources:

```bash
kubectl config current-context
kubectl get storageclass local-path
bash helm/eck-stack/install.sh
kubectl get elasticsearch,kibana,beats -n logging
kubectl get pods,ingress -n logging
```

Kibana's generated `elastic` password is in Secret
`elasticsearch-es-elastic-user`; never put it in values or print it into logs.
For release settings, ingress details, and log queries, see `README.md`. Keep
the stack and operator version pins aligned. `local-path` data is node-local;
back it up before replacing the cluster or PVC.
