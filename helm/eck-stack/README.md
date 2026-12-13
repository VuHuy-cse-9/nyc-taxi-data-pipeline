# ECK managed logging stack

This directory contains the vendored Elastic `eck-stack` chart and a values file for Elasticsearch, Kibana, and Filebeat in the `logging` namespace. `../eck-operator` contains the ECK operator chart and CRDs required to manage these resources.

The values configure a single Elasticsearch node with a 10 Gi persistent volume, one Kibana instance, and a Filebeat DaemonSet that writes node container logs directly to Elasticsearch. The Elasticsearch pod requests and limits 2 Gi of memory. Configure `vm.max_map_count=262144` on Kubernetes nodes before enabling memory mapping.

The Elasticsearch claim is retained when you uninstall the Helm release. Reinstalling with the same namespace, Elasticsearch name, and node-set name reuses the existing indices and ingest pipeline. [ECK volume claim retention](https://www.elastic.co/docs/deploy-manage/deploy/cloud-on-k8s/volume-claim-templates)

## Install

From any working directory, run:

```bash
bash helm/eck-stack/install.sh
```

The script uses the current Kubernetes context. Set `KUBE_CONTEXT` to select another one, or `ELK_NAMESPACE`, `ELK_RELEASE_NAME`, `ECK_OPERATOR_NAMESPACE`, and `ECK_OPERATOR_RELEASE_NAME` to override the defaults. It installs the ECK operator by default; set `INSTALL_ECK_OPERATOR=false` if a compatible operator is already installed and watches the `logging` namespace. Helm and kubectl must be installed. Installing the operator requires permissions to install cluster-scoped CRDs and resources. The cluster also needs a default StorageClass, or set `storageClassName` in `values-logging.yaml`.

The charts are pinned to ECK operator `3.5.0` and eck-stack `0.20.0`; the stack components are set to `9.5.6`. To update them, refresh the vendored charts and review their values before changing the pins.

## Kibana login credentials

Log in with username `elastic`. ECK generates the password and stores it in the `elasticsearch-es-elastic-user` Secret. Retrieve it in your terminal with:

```bash
kubectl -n logging get secret elasticsearch-es-elastic-user -o go-template='{{.data.elastic | base64decode}}'
```

The Secret `elk-stack-eck-kibana-kibana-user` is an internal Kibana-to-Elasticsearch credential, not the browser login. To rotate the `elastic` password, delete `elasticsearch-es-elastic-user`; ECK will recreate it with a new generated password. Clients using the old password must be updated. See [ECK credential management](https://www.elastic.co/docs/deploy-manage/users-roles/cluster-or-deployment-auth/managed-credentials-eck).

## Access Kibana through NGINX Ingress

The values create an Ingress using class `nginx` at `http://kibana.localhost:8080`. Both the external route and the NGINX-to-Kibana backend use HTTP for this localhost-only development setup. For a non-local endpoint, enable ingress TLS with a trusted certificate, restore Kibana's ECK-managed HTTP TLS, set `eck-kibana.config.server.publicBaseUrl` to the HTTPS URL, and remove the local `xpack.security.secureCookies` override.

Retrieve the initial `elastic` password with:

```bash
kubectl -n logging get secret elasticsearch-es-elastic-user \
  -o go-template='{{.data.elastic | base64decode}}'
```

## Access Kibana with port-forward

```bash
kubectl -n logging port-forward service/elk-stack-eck-kibana-kb-http 5601:5601
```

Open `https://localhost:5601`.

```bash
kubectl -n logging get secret elasticsearch-es-elastic-user \
  -o go-template='{{.data.elastic | base64decode}}{{"\n"}}'
```

Kibana and Elasticsearch use the ECK-generated self-signed certificate, so the browser will show a certificate warning for this local port-forward.

## Collect Kubernetes container logs

Filebeat runs as a DaemonSet, so each node reads its local `/var/log/containers/*.log` files. That path includes container stdout/stderr logs from pods in **all namespaces**. Filebeat enriches events with host and Kubernetes metadata and keeps its read offsets on the node across pod restarts. A cluster-wide read-only role lets Filebeat look up pod, namespace, and node metadata.

Filebeat sends events over TLS to daily indices named `kubernetes-logs-YYYY.MM.dd` using credentials and a CA managed by ECK. Its writer role is restricted to the log index pattern. `install.sh` installs the `kubernetes-container-logs` ingest pipeline before enabling Filebeat. This pipeline fills missing Kubernetes fields from the log filename and extracts `log.level` when present. After editing the pipeline definition, run `configure-ingest.sh` to apply it. In Kibana Discover, select `kubernetes-logs-*` with `@timestamp` as the time field.

This collects container logs written to stdout and stderr. Applications that only write logs to files inside their containers need to emit logs to stdout/stderr or require a separate volume-based input.

## Application Services Logs dashboard

Open the [Application Services Logs dashboard](http://kibana.localhost:8080/app/dashboards#/view/7f2f6570-7389-42c4-9d1c-402d9c254932) in Kibana. It shows log volume over time, event counts by namespace, recent application logs, and messages containing `error`, `exception`, or `fatal`. The panels exclude Kubernetes, Elastic, monitoring, and ingress namespaces, and omit older events without parsed namespace metadata.

The dashboard definition is in `dashboards/application-logs.json`. It was created through Kibana's Dashboards API; to recreate it in Kibana, POST that JSON to `/api/dashboards`. The current cluster has very little application log traffic outside the platform namespaces, so the panels may look sparse until your application services are running and writing to stdout/stderr.
