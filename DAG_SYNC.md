# Jenkins DAG sync to Airflow

This guide describes a DAG-only delivery flow for the k3d deployment in this
repository. Airflow mounts a persistent volume at its DAG folder. Jenkins
checks out and validates a Git commit, then runs a temporary Jenkins build
agent in the `orchestrator-ns` namespace with that PVC mounted. The agent copies the
selected DAG files into the volume. Airflow's DAG processor discovers the
updated files on its next scan; DAG-only releases do not rebuild the Airflow
image or run a Helm upgrade.

There is no Airflow DAG involved in deploying DAG code. Jenkins owns checkout,
validation, publication, and reporting. The temporary agent is simply a
Jenkins build pod with access to the Airflow PVC.

## Design and constraints

- Source: `src/offline_pipeline/orchestrator/dags/kubernetes/`. The Compose
  DAGs elsewhere under `dags/` are not published by this flow.
- Airflow DAG folder: `/opt/airflow/dags/current`.
- PVC: `airflow-dags`, mounted at `/opt/airflow/dags` in Airflow and in the
  DAG-sync Jenkins agent.
- Versioned content: `/opt/airflow/dags/releases/<git-sha>/`; `current` is
  atomically switched to a completed release.
- GitHub credentials stay in Jenkins Credentials. The Airflow namespace does
  not need GitHub credentials or a publisher Job.

PVCs are namespace-scoped, so an agent in `jenkins` cannot mount a claim in
`orchestrator-ns`. The DAG-sync Jenkins agent must run in `orchestrator-ns`. The current
Jenkins Kubernetes plugin configuration defaults build agents to `jenkins`;
configure a job-specific pod template/agent namespace for this pipeline. The
Jenkins controller's Kubernetes identity must be allowed to create, inspect,
and delete that agent pod in `orchestrator-ns`. The existing `jenkins-deployer`
identity and its RoleBinding provide application deployment permissions to
build agents, but do not automatically grant the controller permission to
schedule agents in another namespace. Add a narrow Role/RoleBinding for the
controller identity if required by the installed Jenkins cloud configuration.

The local k3d cluster is single-node. Its `local-path` PVC can be mounted by
Airflow and Jenkins agent pods on that node. This is useful for development,
not resilient multi-node production storage. Production should use a supported
shared storage class (usually `ReadWriteMany`) and verify concurrent mount,
durability, backup, rename, and symlink behavior. `ReadWriteOnce` means one
node, not one pod; several pods on the single k3d node can generally use it.

## 1. Configure Airflow to mount a DAG PVC

The vendored Airflow chart already supports DAG persistence and creates a PVC
named `<release>-dags`, which is `airflow-dags` for this release. The settings
are now in the existing `helm/airflow/values-k3d.yaml`:

```yaml
dags:
  mountPath: /opt/airflow/dags
  persistence:
    enabled: true
    size: 1Gi
    storageClassName: local-path
    accessMode: ReadWriteOnce
    existingClaim: ""
  gitSync:
    enabled: false

config:
  core:
    dags_folder: /opt/airflow/dags/current
  dag_processor:
    parsing_processes: 1
    min_file_process_interval: 30
```

The k3d values configure the PVC, set the DAG folder to its `current`
subdirectory, and retain the FAB auth manager. The old custom ConfigMap
`volumes` and `volumeMounts` have been removed. The chart mounts its DAG PVC in
the DAG processor and in the KubernetesExecutor task pod template. Keep
`dags.mountPath` and `config.core.dags_folder` aligned.

The DAG PVC holds Python source only. Providers and other Python dependencies
must already be installed in the Airflow image. A dependency, provider, or
Airflow-version change still needs the Airflow image deployment process.

Apply the storage change using the existing values file:

```bash
helm upgrade --install airflow helm/airflow -n orchestrator-ns --create-namespace \
  -f helm/airflow/values-k3d.yaml --wait --timeout 15m
kubectl -n orchestrator-ns get pvc airflow-dags
kubectl -n orchestrator-ns get pods
```

The Airflow and bundled PostgreSQL chart now read credentials and encryption
keys from the `airflow-runtime-secrets` Secret. Keep this Secret out of Git;
manage its values through your approved secret-management process. Its keys
include the metadata connection URL, both PostgreSQL passwords, the Airflow
admin login, and the existing Fernet, API, and JWT keys.

This initial migration changes Airflow pod mounts and may restart Airflow
Deployments. Schedule it as a maintenance change, verify the current release,
and confirm the PVC is mounted before enabling the Jenkins sync pipeline.

## 2. Allow Jenkins to launch the DAG-sync agent

The pipeline is defined in
[`src/offline_pipeline/orchestrator/Jenkinsfile`](src/offline_pipeline/orchestrator/Jenkinsfile).
Its job-specific Kubernetes pod runs in `orchestrator-ns`, mounts `airflow-dags` at
`/opt/airflow/dags`, and uses the existing pinned Jenkins Kubernetes agent
image. Other Jenkins pipelines continue to run in the `jenkins` namespace.

Apply the DAG-sync service account and the narrow pod-scheduling RoleBinding
from the Jenkins RBAC manifest:

```bash
kubectl apply -f helm/jenkins/deployer-rbac.yaml
kubectl auth can-i create pods -n orchestrator-ns \
  --as=system:serviceaccount:jenkins:jenkins
```

The authorization check should return `yes`. The Jenkins controller's service
account creates and manages the agent pod. The agent runs as
`airflow-dag-sync-agent` with its API token disabled; it needs no Kubernetes
API permissions to write the mounted volume.

The `orchestrator-ns` namespace needs the `harbor-image-pull` Secret so the agent can
pull the image. Jenkins checks out GitHub using the credentials configured on
the Jenkins job's SCM; no GitHub credential is copied to Kubernetes.

Register the job using the existing job setup. The single-branch job is
`offline-airflow-dag-sync` and uses `GITHUB_BRANCH` (default `dev`). To add or
refresh it, rerun `src/jenkins/create-pipelines.sh`; to enable its `main` and
`dev` branch jobs, rerun `src/jenkins/configure-multibranch-jobs.groovy` from
the Jenkins Script Console. The Jenkins pipeline configuration must have the
Kubernetes cloud plugin used by the other build agents.

## 3. Jenkins checkout, validation, and publication

The checked-in Jenkinsfile performs the following:

1. Use Jenkins Credentials to check out the intended branch and resolve its
   full commit SHA. Publish that exact commit, not a moving branch name.
2. Select only
   `src/offline_pipeline/orchestrator/dags/kubernetes/*.py` and any explicitly
   approved shared DAG modules. Reject an empty selection and unexpected
   files. The Compose DAGs should not be copied into this folder.
3. Validate Python syntax before touching the active version. Airflow then
   parses the published files in its DAG processor; check the Airflow UI or
   processor logs for import errors after the Jenkins build.
4. Copy files into a new release directory on the mounted claim:
   `/opt/airflow/dags/releases/<full-sha>.tmp`. Once the copy is complete,
   rename it to `/opt/airflow/dags/releases/<full-sha>`.
5. Create a temporary symlink to `releases/<full-sha>` and atomically rename
   the symlink to `current`. Do not delete or overwrite the live DAG directory
   file by file. The final symlink rename is the activation point.
6. Wait for Airflow to scan the folder, inspect DAG processor import errors,
   and verify expected DAG IDs in Airflow before marking the build successful.
   Record the deployed Git SHA in Jenkins.

Serialize publishes using Jenkins `disableConcurrentBuilds()` and a lock
around the copy/switch step. Make publishing idempotent: re-publishing the
same SHA should safely reuse a completed release or clean only its incomplete
`.tmp` directory. Retain the current and previous release for rollback; prune
older versions only after successful parse and an agreed retention period.

The final implementation should verify that the selected filesystem supports
symlinks and atomic rename within one PVC. If the production storage backend
does not provide those semantics, use a versioned directory and a controlled
pointer/rollout mechanism supported by that backend rather than assuming the
symlink switch is atomic.

The single-branch job is triggered by repository changes through the existing
GitHub webhook. It republishes the current Kubernetes DAG folder for each
build. Changes to providers, Python dependencies, or the Airflow version
belong in the Airflow image pipeline.

## 4. Verify and roll back

Check the DAG folder from Airflow and the agent logs from Jenkins:

```bash
kubectl -n orchestrator-ns exec deployment/airflow-dag-processor -- \
  sh -c 'readlink /opt/airflow/dags/current && ls -l /opt/airflow/dags/current'
kubectl -n orchestrator-ns logs deployment/airflow-dag-processor --since=10m
```

Confirm the expected DAG IDs in the Airflow UI/API and check processor logs
for import errors. Visibility is not instantaneous: the configured
`min_file_process_interval` controls the minimum file parsing interval.

For rollback, rerun the pipeline against the previous known-good commit or
switch `current` to the retained previous release from a serialized Jenkins
build on the same mounted PVC. Do not change the volume while another publish
is active. File publication can occur while task pods are running, but DAG
changes should remain backward-compatible with queued/running task instances;
test changes to task IDs, schedules, and serialized parameters carefully.

## 5. Production readiness

- Use supported shared storage for multi-node Airflow and Jenkins agents; test
  access mode, durability, backups, symlink/rename semantics, and recovery.
- Keep GitHub credentials in Jenkins Credentials with read-only repository
  access. Never write them to the DAG volume or build logs.
- Pin the Jenkins agent image and validate with matching Airflow/provider
  versions.
- Restrict the Jenkins controller's cross-namespace pod permissions and do
  not grant the build agent broad Kubernetes API access.
- Test failed validation, interrupted copy, storage outage, parse errors,
  rollback, and a DAG publish while tasks run before production use.
- Treat the first ConfigMap-to-PVC migration as an Airflow Helm change with a
  maintenance window. Subsequent DAG-only updates use Jenkins without a Helm
  upgrade or Airflow image rollout.
