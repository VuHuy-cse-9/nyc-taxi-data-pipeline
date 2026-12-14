# Infisical Deployment and Secret Migration Plan

This document records the original Infisical rollout. See the [current Kubernetes layout](README.md#kubernetes-setup) and [Infisical k3d guide](helm/infisical/README-k3d.md) for deployment namespaces.

## Implementation status on `feat/infisical`

- Vendored and pinned the Infisical standalone chart at `1.12.16` / `v0.167.26` under `helm/infisical` and deployed it in `secret-management`.
- Generated bootstrap, PostgreSQL, and Redis credentials into namespace-local Kubernetes Secrets using `helm/infisical/install-k3d.sh`; those values are not in Git.
- Vendored and deployed the Infisical Secrets Operator at `0.11.22` in `secret-management`, scoped to `monitoring` and `spark`.
- Configured Spark to sync the `minio_access_key` and `minio_secret_key` keys from `data-platform-storage-vs-z0` in `dev`. The live operator authenticates and syncs `spark/minio-root-credentials`.
- Removed the manual Spark Secret copy from the deployment instructions. The Grafana migration is deferred.

## Goal

Centralize application credentials and shared secrets in Infisical while letting existing Kubernetes workloads continue to consume native Kubernetes Secrets. Infisical should become the source of truth; Kubernetes Secrets remain the delivery mechanism for workloads that already use them.

This plan is based on the repository configuration and a metadata-only inspection of the current `k3d-data-platform-cluster`. No Secret values were read.

## Current secret management

The repository currently uses several patterns:

1. **Local env files and scripts.** The root `.env`, dashboard `.env.runtime`, and ignored application `.env` files supply credentials to Compose services and Kubernetes provisioning scripts. Helpers create or copy Secrets for Hive Metastore, Trino, Superset, MinIO, and Feast. For example, Feast copies datamart credentials into `feast-runtime-credentials` in both `feature-store` and `airflow`.
2. **Chart-generated and operator-managed Secrets.** Airflow can generate keys and connection Secrets. MinIO can generate credentials unless configured with an existing Secret. Operators also create internal TLS certificates and other implementation Secrets.
3. **Service-specific credential stores.** Jenkins keeps GitHub and Harbor credentials in Jenkins Credentials. Debezium's Compose submitter reads database values from `.env`; Harbor and Kafka Connect have service-specific configuration and workflows.

### Live Kubernetes Secret inventory

The current cluster shows these application-level Secrets (names and namespaces only):

| Secret / Secret family | Namespace(s) | Purpose or observation |
|---|---|---|
| `harbor-image-pull` | `airflow`, `confluent`, `data-platform`, `feature-store`, `flink`, `jenkins` | Repeated private-registry pull credentials. |
| `datamart-postgres-auth` | `data-platform` | Datamart PostgreSQL credentials, consumed by other stacks. |
| `minio-root-credentials` | `storage-lakehouse` | Root credentials used by the MinIO server. |
| `minio-root-credentials` | `spark` | Synced by Infisical for Spark. Prefer scoped MinIO service credentials for application clients where feasible. |
| `hive-metastore-auth` | `data-platform` | Hive Metastore database and related credentials. |
| `trino-catalog-credentials` | `trino` | Credentials used by Trino catalogs. |
| `feast-runtime-credentials` | `feature-store`, `airflow` | Feast runtime credentials copied to both namespaces. |
| `superset-env`, `superset-db-auth`, `superset-config` | `superset` | Superset application/admin environment, metadata database credentials, and config. |
| `grafana-admin` | `monitoring` | Grafana administrator credentials. |
| `airflow-login`, `airflow-metadata`, `airflow-fernet-key`, `airflow-jwt-secret`, `airflow-api-secret-key`, `airflow-broker-url`, `airflow-postgresql` | `airflow` | Mix of login/database credentials and Airflow application signing keys. The Helm release is currently reported as failed; stabilize it before using it as a migration baseline. |
| `jenkins` | `jenkins` | Jenkins chart/application credentials; separate GitHub and Harbor credentials are in Jenkins Credentials. |

The cluster also has chart/operator-generated certificates, webhook keys, monitoring Secrets, service-account tokens, and Helm release records. Those are not all application credentials and should not be migrated indiscriminately.

### Repository-specific observations

- `helm/airflow/values-k3d.yaml` contains `CHANGE_ME` placeholders for its bundled PostgreSQL credentials. Airflow charts also manage internal signing and connection Secrets.
- `helm/minio/values-k3d.yaml` already references the existing `minio-root-credentials` Secret.
- Hive Metastore, Trino, and Superset use helper scripts to source local env files and create Kubernetes Secrets.
- Feast's sync script derives runtime credentials from `datamart-postgres-auth` and writes `feast-runtime-credentials` into two namespaces.
- Jenkins credentials and Compose secrets are outside the Kubernetes Secret sync path today.

### Datamart PostgreSQL inventory

The Kubernetes datamart runs as `data-platform/datamart-postgres`. Its
PostgreSQL 17 service is
`datamart-postgres.data-platform.svc.cluster.local:5432`, the database is
`datamart`, and the 10 GiB `data-platform/datamart-postgres` PVC holds its data.
The `public` schema contains taxi marts, the Team A dashboard table,
`online_feature`, and Feast registry tables.

| Consumer | How it connects | Current source of connection settings |
|---|---|---|
| PostgreSQL server and metrics exporter | Direct | `data-platform/datamart-postgres-auth` has `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD`. The ignored local manifest is `helm/postgres/datamart-postgres-secret.yaml`. |
| Trino | Direct via the `datamart` JDBC catalog | `helm/trino/values-k3d.yaml` sets the endpoint. `trino/trino-catalog-credentials` supplies `DATAMART_DB`, `DATAMART_USER`, and `DATAMART_PASSWORD`. `helm/trino/create-secrets.sh` reads them from the root `.env`. That Secret also holds MinIO keys. |
| Confluent Kafka Connect | Direct. The JDBC sink writes Flink features to `public.online_feature`. | The `online_feature_sink_connector` service in `local/docker-compose.source.yaml` registers the connector using `DATAMART_*` settings from the root `.env`. The registered connector has its own configuration in Kafka Connect. |
| Airflow Team A dashboard task | Direct for the dashboard write | `src/offline_pipeline/orchestrator/dags/kubernetes/team_a_dashboard_pod_dag.py` passes Airflow `DATAMART_*` Variables to the task pod. Airflow has a separate metadata PostgreSQL database. |
| Feast APIs and Airflow Feast materialization | Direct for the SQL registry. Offline reads go through Trino; the online store is Redis. | `feature-store/feast-runtime-credentials` and `airflow/feast-runtime-credentials` contain the datamart fields and a derived `FEAST_REGISTRY_URL`. `helm/feast-api/scripts/sync-runtime-secret.py` creates both copies. |
| Superset dashboard | Through Trino's `datamart` catalog | The dashboard provisioner uses a Trino URI. `superset/superset-env` also contains a duplicate datamart credential set. Superset has a separate metadata PostgreSQL database. |

The Trino, Superset, and two Feast Secret copies matched all three fields in
`data-platform/datamart-postgres-auth` in the live check. PostgreSQL showed
connections from Confluent Kafka Connect and the exporter at the time of
inspection. The Feast API deployments were unavailable at that time.

The five `postgres_golden_*` keys in `data-platform-storage-vs-z0` / `dev` now supply
Trino and the Airflow materialization and dashboard tasks. Trino uses
`trino-datamart-credentials` through its Helm overlay. Airflow uses
`airflow-datamart-credentials`, including for the Spark JDBC dashboard write.
The Kafka Connect worker uses `connect-datamart-credentials`. The
`online-feature-sink` connector and its task are running with config provider
references, and PostgreSQL shows a connection from the worker.

The published Airflow DAGs load without import errors in Airflow. The Feast
materialization container still fails on a missing Python `trino` module,
which also affected runs before the datamart cutover.

The root `.env` also supplies local Compose settings. Keep the local
`datamart_db` configuration distinct from the in-cluster service DNS. Hive
Metastore and Infisical each have their own PostgreSQL service.

## Recommended design

Deploy two separate components:

1. **Self-hosted Infisical** as the secret source of truth.
2. **Infisical Kubernetes Operator** to sync selected Infisical values into native Kubernetes Secrets.

The existing application charts can initially keep referring to the same Secret names and keys. This avoids coupling the first migration to changes in each app's Helm chart. Infisical's operator supports syncing secrets from Infisical into Kubernetes resources: [Infisical Kubernetes Operator](https://github.com/Infisical/kubernetes-operator).

Use Kubernetes authentication for the operator if supported by the selected operator version, with narrowly scoped service identities and project/environment access. Separate application secrets by workload where practical rather than giving every consumer one broad credential. Use clear project/environment boundaries and document which workload owns each credential.

### Bootstrap and persistence

Infisical must start before it can provide credentials to other apps. Keep its bootstrap values—encryption key, authentication secret, database credentials, and any required Redis credentials—in a manually provisioned Kubernetes Secret or another independent trusted store. Do not make Infisical fetch the credentials it needs to start itself.

Persist Infisical's state and establish backup and restore procedures before making it the only source of critical credentials. Infisical's Kubernetes reference architecture treats PostgreSQL as core persistent state and discusses Redis and backup/storage: [Infisical Kubernetes architecture](https://github.com/Infisical/infisical/blob/main/docs/self-hosting/reference-architectures/on-prem-k8s-ha.mdx). This cluster uses node-local `local-path` storage, suitable for this local deployment but not highly available storage.

## Migration plan

### 1. Add the Infisical Helm deployment

Create a dedicated namespace and a pinned, documented deployment configuration. Configure persistent storage, ingress and TLS, resource settings, and bootstrap secrets. Document the supported upgrade path and backup/restore process. Confirm the current official chart name, chart version, and values before implementation.

### 2. Install and configure the Kubernetes Operator

Install the Infisical Kubernetes Operator separately from the Infisical service. Configure its connection and authentication, and grant only the permissions needed to create/update Secrets in the intended namespaces. Pin the operator/chart version and CRD API version.

### 3. Establish the Infisical secret layout

Create projects/environments and entries for stable credentials. Initial candidates:

- Datamart PostgreSQL credentials, used by Trino, Kafka Connect, Feast, the Airflow dashboard task, and the PostgreSQL exporter.
- MinIO credentials; prefer separate limited service credentials for application clients rather than distributing the root credential.
- Hive Metastore database credentials.
- Superset administrator and metadata database credentials.
- Airflow database/admin values after the failed Helm release is stable.
- Harbor registry pull credentials and Jenkins GitHub/Harbor credentials if those are also in scope for centralization.
- Grafana administrator credentials.

Keep unrelated credentials separate. In particular, don’t reuse the MinIO root key as the general application identity, or reuse database credentials across clients without a concrete need.

### 4. Sync existing Secret contracts

Create `InfisicalSecret` resources to write to current Secret names and keys at first. Preserve these names/contracts during the initial cutover:

- `datamart-postgres-auth`
- `minio-root-credentials` (then migrate clients to scoped credentials)
- `hive-metastore-auth`
- `trino-catalog-credentials`
- `superset-env` and `superset-db-auth`
- `feast-runtime-credentials`
- `grafana-admin`
- selected Airflow credentials, once its configuration is stable
- `harbor-image-pull` in namespaces that require private image pulls, if the chosen operator workflow supports the docker config Secret type and key layout

Verify the selected operator's current CRDs and Helm values against the pinned release documentation before writing manifests. Avoid putting secret values in Helm values, manifests, or rendered command output.

### 5. Cut over one workload at a time

Start with a low-impact workload and confirm that the operator reconciles the Secret with the expected keys (without printing values). Then migrate shared datamart and MinIO consumer paths, followed by the remaining apps. Ensure that the source service and Infisical entry are updated together during rotations. Restart or roll out workloads that read credentials only at startup. Confirm whether the pinned operator release supports workload reloads before relying on automatic reload behavior.

### 6. Update provisioning and Compose workflows

Once each workload has been migrated, replace the matching local-file-to-Kubernetes helper flow with documented Infisical sync resources. In particular, review the Hive, Trino, Superset, and Feast scripts. Keep Compose secret delivery separate initially; it can later use the Infisical CLI or SDK if desired. Avoid a simultaneous Compose and Kubernetes migration.

### 7. Keep internally generated Secrets with their owners

Leave chart/operator-generated signing keys, webhook certificates, admission certificates, service-account tokens, and similar implementation resources under their owning charts/controllers unless there is a specific rotation or recovery requirement. For app secrets that must remain stable across upgrades, use each chart's supported existing-Secret settings, populated by Infisical sync.

### 8. Document operations and recovery

Document:

- Infisical bootstrap access and the location/recovery process for bootstrap secrets.
- Database and persistent-volume backups, restore steps, and periodic restore checks.
- Encryption-key recovery requirements.
- Operator outage behavior and how to restore or manually recreate a required Kubernetes Secret.
- Rotation steps for each backing service and its consumers.
- Namespace and service identity access boundaries.
- Secret naming, ownership, environment mapping, and audit practices.

Already-running pods with mounted/injected Kubernetes Secrets can generally continue using their current values during a temporary Infisical outage, but new syncs and updates will be unavailable until Infisical and the operator recover.

## Suggested rollout order

1. Resolve the failed Airflow release separately; verify its intended DB and key configuration.
2. Deploy Infisical with bootstrap credentials and durable backups.
3. Install the operator and validate authentication with a harmless test Secret.
4. Migrate one low-impact Secret and consumer.
5. Migrate datamart and MinIO credentials and their Kubernetes consumer Secrets.
6. Migrate Hive Metastore, Trino, Superset, Feast, Grafana, and Airflow credentials.
7. Decide whether to migrate Harbor pull credentials and Jenkins' GitHub/Harbor credentials into Infisical.
8. Remove obsolete copy scripts and duplicate manual provisioning only after all consumers have been verified.
9. Consider Compose integration separately.

## Scope boundary

This plan centralizes selected application credentials and stable keys. It does not require moving every Kubernetes Secret into Infisical. Kubernetes Secrets remain visible to authorized cluster users and are not encrypted at rest by Infisical once synced; cluster RBAC and encryption-at-rest configuration still matter. Keep certificates, service-account tokens, generated Helm internals, and other controller-owned resources under their owners unless there is a specific operational reason to manage them centrally.
