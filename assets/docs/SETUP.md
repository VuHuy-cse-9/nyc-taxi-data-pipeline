# Set up the NYC Taxi Data Platform on k3d

This guide starts with a fresh clone on a Linux Docker host. Run the commands
from the repository root. The single-node k3d cluster hosts the pipelines,
analytics, and operations services. Docker Compose on the same host runs Harbor
and the simulated source systems. The cluster starts with empty databases,
object stores, and Airflow history.

1. [Create the cluster](#1-create-the-k3d-cluster).
2. [Install ingress and Harbor](#2-install-ingress-and-harbor).
3. [Set up Infisical and Harbor pull credentials](#3-set-up-infisical).
4. [Build, publish, and deploy the offline pipeline](PIPELINES.md#4-deploy-the-offline-pipeline).
5. [Build, publish, and deploy the online pipeline](PIPELINES.md#5-deploy-the-online-pipeline).
6. [Deploy Trino, Superset, and Feast](SERVICES.md#6-deploy-analytics-and-feature-serving).
7. [Install monitoring](SERVICES.md#7-install-monitoring).
8. [Install centralized logging](SERVICES.md#8-install-centralized-logging).
9. [Install Jenkins CI/CD](SERVICES.md#9-install-jenkins).

## Prerequisites

| Component | Version observed on the reference host |
| --- | --- |
| k3d | v5.9.0 |
| K3s | v1.35.9+k3s1, pinned by the cluster script |
| kubectl | v1.35.0 |
| Helm | v4.3.0 |
| Docker Engine and Compose plugin | v28.1.1 and v2.10.2 |
| Harbor | v2.15.5 |

Install Git, Bash, Python 3, OpenSSL, curl, and GNU tar alongside those tools.
Use a local Docker daemon, with access to Docker Hub, GHCR, Quay, the Helm and
Maven repositories, and the NYC TLC download host. The reference system uses
Linux on amd64. On other architectures, check image and Python wheel
availability before building.

The reference node had 20 logical CPUs and about 62.7 GiB allocatable RAM.
On 2026-12-13, `kubectl top nodes` reported **1,959m CPU and 47,698 MiB
(46.6 GiB) RAM**. The cluster had **19 PVCs requesting 149.5 GiB**. The active
Compose source containers used about **7.6 GiB** in a separate Docker sample.
These are measurements from one workload mix. For a comparable full install,
budget around 64 GiB RAM and at least 200 GiB of free Docker storage for PVC
data, datasets, images, and build cache. Recheck under your workload.

```bash
k3d version
kubectl version --client
helm version
docker version
docker compose version
docker system df
# After the cluster and workloads are running
kubectl top nodes
kubectl get pvc -A
docker stats --no-stream
```

Choose a stable LAN IP for the Docker host. Pods and Compose containers use
it for Harbor proxy traffic and access to PostgreSQL, Cassandra, and the
MongoDB replica set. Make ports 8080 (ingress), 5000 (Harbor), 10001
(PostgreSQL), 9042 (Cassandra), and 27017 (MongoDB) available on the trusted
development host. The cluster script binds API port 6443 to loopback.

## 1. Create the k3d cluster

```bash
scripts/setup/foundation/cluster.sh
kubectl config current-context
kubectl get nodes -o wide
kubectl get storageclass local-path
```

The script creates `data-platform-cluster` with one server and zero agents,
disables Traefik and ServiceLB, and maps host port 8080 to NGINX NodePort
32219 through the k3d load balancer. It loads the HTTP Harbor registry mirror
into K3s at creation time. The fixed cluster name matches the Compose network
and Kafka advertised broker hostname. On reruns the script starts the
existing cluster. If you created it separately, verify the NodePort mapping
and [configure the K3s registry mirror](../../helm/harbor-proxy/README.md).
[Cluster creation flags](https://k3d.io/v5.9.0/usage/commands/k3d_cluster_create/)

| Namespace | Workloads |
| --- | --- |
| `nginx-ingress`, `image-registry`, `secret-management` | NGINX, Harbor proxy, Infisical and Secrets Operator |
| `storage-ns` | MinIO and datamart PostgreSQL |
| `computing-ns` | Hive Metastore, Spark, Flink, Trino |
| `orchestrator-ns` | Airflow, Airflow metadata database, task pods |
| `message-queue-ns` | Confluent Platform and Debezium |
| `dashboard-ns`, `feature-serving-ns` | Superset, Feast APIs, Redis |
| `monitoring`, `logging`, `elastic-system`, `jenkins` | Prometheus, Grafana, Elastic, Jenkins |

PVCs use node-local storage. Preserve the cluster and back up state you want
to move to another host before deleting the cluster.

## 2. Install ingress and Harbor

### NGINX

```bash
scripts/setup/foundation/install.sh ingress
kubectl -n nginx-ingress get svc nginx-ingress-ingress-nginx-controller
```

The script installs the Prometheus CRDs early so charts can create
`ServiceMonitor` resources before Prometheus runs. NGINX also routes Kafka on
TCP NodePort 30092 inside the k3d Docker network. The vendored ingress-nginx
controller is retired and receives no security updates. Use this profile on a
trusted development network.
[Kubernetes ingress-nginx retirement notice](https://kubernetes.io/blog/2026/03/30/kubernetes-v1-36-sneak-peek/#ingress-nginx-retirement)

### Harbor on the Docker host

Use the bundled Harbor installer to generate Compose configuration in an
ignored local directory. The generated Compose file contains this host's
paths and credentials.

```bash
mkdir -p assets/volumes/harbor-setup
tar -xzf src/harbor/harbor-online-installer-v2.15.5.tgz -C assets/volumes/harbor-setup
cd assets/volumes/harbor-setup/harbor
umask 077
cp -n harbor.yml.tmpl harbor.yml
```

Edit the generated `harbor.yml` and set the following fields. Use unique
passwords and keep the file private.

| Field | Value |
| --- | --- |
| `hostname` | The Docker host's LAN address |
| `http.port` | `5000` |
| `https` | Comment out the HTTPS block for this local HTTP profile |
| `external_url` | Leave commented so Harbor can issue registry tokens for the hostname used by the client |
| `harbor_admin_password`, `database.password` | Your local credentials |
| `data_volume` | Absolute path to a dedicated writable data directory, such as `assets/volumes/harbor-data` resolved from the repo root |

Run the installer from that directory, then return to the repository root.
[Harbor installation and configuration](https://goharbor.io/docs/2.15.0/install-config/)

```bash
bash install.sh
docker compose ps
curl -fsS http://localhost:5000/api/v2.0/ping
cd ../../../..
```

Open [Harbor](http://localhost:5000), sign in as `admin`, and create a private
project called `nyc-data-platform`. Create a project robot account with
pull and push permissions for builds, and a separate pull-only account for
Kubernetes. Save the generated robot secrets.

### Connect k3d and Docker to Harbor

```bash
export HARBOR_REGISTRY=localhost:5000
export HARBOR_K3D_REGISTRY=harbor.code-repository.services.local:5000
export HARBOR_PROXY_HOST=192.0.2.10  # Replace with the Harbor host's LAN IP
scripts/setup/foundation/install.sh harbor-proxy
curl -fsS http://harbor.localhost:8080/api/v2.0/ping

read -rp 'Harbor push robot username: ' HARBOR_PUSH_USER
docker login "$HARBOR_REGISTRY" --username "$HARBOR_PUSH_USER"
```

Docker publishes to `HARBOR_REGISTRY`. Kubernetes pulls the same project and
tags through `HARBOR_K3D_REGISTRY`. CoreDNS resolves the hostname for pods,
and the script adds it to each k3d node's hosts file for containerd. Restart an
existing cluster after changing its K3s registry configuration. The host-side
loopback address works for the local Docker daemon. If you use a LAN address
for host-side pushes over HTTP, configure that address as an insecure
registry on your Docker daemon.
[Harbor HTTP configuration](https://goharbor.io/docs/2.15.0/install-config/configure-yml-file/)

## 3. Set up Infisical

```bash
scripts/setup/foundation/install.sh infisical
kubectl -n secret-management get pods,pvc
kubectl -n secret-management get secret infisical-runtime \
  -o jsonpath='{.data.INSTANCE_SETUP_TOKEN}' | base64 --decode
printf '\n'
```

Use the token privately at [Infisical owner signup](http://infisical.localhost:8080/admin/signup).
Create a Secrets Management project with a Development environment whose slug
is `dev`. Copy the **project slug** from settings. Create the `/registry`
folder and add `HARBOR_DOCKER_CONFIG_JSON` there. Its value is the raw,
single-line Docker config JSON. Generate it locally with the pull-only robot
account and paste the output into Infisical.

```bash
python3 - <<'PY'
import base64
import getpass
import json

with open("/dev/tty") as terminal:
    print("Harbor pull robot username: ", end="", flush=True)
    username = terminal.readline().strip()
password = getpass.getpass("Harbor pull robot secret: ")
auth = base64.b64encode(f"{username}:{password}".encode()).decode()
print(json.dumps({"auths": {"harbor.code-repository.services.local:5000": {"auth": auth}}}))
PY
```

Create a machine identity with read access to `dev` at `/registry`, enable
Universal Auth, and generate a client secret that permits repeated logins.
The script prompts for the client ID and secret and syncs
`harbor-image-pull` in each consuming namespace. Treat the generated JSON
and auth credentials as secrets.

```bash
export INFISICAL_PROJECT_SLUG=your-project-slug
scripts/setup/foundation/sync-registry-secret.sh
kubectl get infisicalstaticsecret -A
```

The target Secrets must have type `kubernetes.io/dockerconfigjson`. Chart
workloads reference the Secrets by name. If an existing installation
manages those Secrets manually, review ownership before enabling the sync.
When you rotate the pull robot secret, update the Infisical value and wait
for reconciliation before testing a new pull.
[Infisical chart and bootstrap guide](../../helm/infisical/README-k3d.md)

Continue with the [offline and online pipelines](PIPELINES.md).
