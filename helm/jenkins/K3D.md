# Jenkins on the local k3d cluster

The upstream Jenkins chart is vendored in `helm/jenkins/` at chart version
5.13.3. Its upstream values are unchanged; `values-k3d.yaml` contains
the settings for this repository's k3d cluster.

The cluster's nginx ingress controller uses the `nginx` IngressClass. k3d
maps host port 8080 to the controller's HTTP NodePort, so Jenkins is reached at
`http://jenkins.localhost:8080/`.

To reproduce the chart setup:

```bash
helm repo add jenkins https://charts.jenkins.io
helm repo update jenkins
helm pull jenkins/jenkins --version 5.13.3 --untar --untardir helm/
```

Run the following from the repository root. Set `HARBOR_REGISTRY` in `.env`
and load it into the shell with `set -a; source .env; set +a`.
Push the custom agent image to Harbor before installing or upgrading Jenkins.
The shared Harbor proxy and k3s registry mirror are configured in
`helm/harbor-proxy/`:

```bash
docker pull jenkins/jenkins:2.590
docker pull docker:28.1.1-dind
set -a
source .env
set +a
docker build -t "nyc-data-platform/jenkins-k8s-agent:2.590-helm" \
  -f src/jenkins/k8s-agent/Dockerfile src/jenkins/k8s-agent
docker tag nyc-data-platform/jenkins-k8s-agent:2.590-helm \
  "${HARBOR_IMAGE}/jenkins-k8s-agent:2.590-helm"
docker push "${HARBOR_IMAGE}/jenkins-k8s-agent:2.590-helm"
```

Install the shared proxy before configuring the k3s registry mirror:

```bash
helm upgrade --install harbor-proxy ./helm/harbor-proxy \
  --namespace registry --create-namespace --wait
```

Copy `helm/harbor-proxy/registries-k3d.yaml` into each k3d node at
`/etc/rancher/k3s/registries.yaml`, then restart that node. The mirror endpoint
uses the Docker network gateway, while the Harbor hostname in image references
and pull Secrets comes from `HARBOR_REGISTRY`. Keep those pull Secrets keyed to
the same registry address.

When the registry IP changes, update `HARBOR_REGISTRY` in the root `.env`, then
rekey the existing pull Secrets using the one in `jenkins` as the source:

```bash
set -a
source .env
set +a
HARBOR_PULL_SECRET_SOURCE_NAMESPACE=jenkins scripts/update-harbor-pull-secrets.sh
```

Install or update the release:

```bash
set -a
source .env
set +a
helm upgrade --install jenkins ./helm/jenkins \
  --namespace jenkins \
  --create-namespace \
  --values helm/jenkins/values-k3d.yaml \
  --set-string "agent.image.registry=${HARBOR_REGISTRY}" \
  --set-string "agent.additionalContainers[0].args=--tls=false --insecure-registry=${HARBOR_REGISTRY}" \
  --wait --timeout 10m
```

The Compose Jenkins home was copied into the Kubernetes PVC, preserving its
folder, 11 pipeline jobs, credentials, users, plugins, and encrypted secrets.
The Compose instance remains available as a fallback; the two instances have
separate homes.

The chart creates an admin password as well. Retrieve it locally from the
controller's mounted secret with:

```bash
kubectl exec -n jenkins -it svc/jenkins -c jenkins -- \
  cat /run/secrets/additional/chart-admin-password
```

The controller has zero built-in executors. The Kubernetes plugin creates a
temporary agent pod for each build, using the `build-agent-group` label already
referenced by the Jenkinsfiles. It allows up to four agents at once. Each pod
has the UV/Python/Docker CLI image and a privileged Docker-in-Docker daemon.
Harbor access is provided by the standalone `harbor-proxy` Service, shared by
Jenkins and other Kubernetes workloads. Jenkins publishes images through the
host LAN IP; k3s/containerd routes workload image pulls through the proxy.

## Jenkins deployment permissions

`deployer-rbac.yaml` creates the `jenkins-deployer` service account and grants
it namespaced permissions in the application namespaces used by this
repository's Kubernetes services. Apply it after those namespaces exist, then
upgrade Jenkins so its Kubernetes build-agent pods use that account:

```bash
kubectl apply -f helm/jenkins/deployer-rbac.yaml
helm upgrade --install jenkins ./helm/jenkins \
  --namespace jenkins \
  --values helm/jenkins/values-k3d.yaml \
  --wait --timeout 10m
```

For a new target namespace, create it administratively and add a RoleBinding to
the `jenkins-application-deployer` ClusterRole in that namespace. Deploy jobs
should target an existing namespace and use Helm's `--namespace` option; this
identity cannot create namespaces or modify cluster-scoped resources. Charts
that install CRDs or cluster-wide RBAC need a separate administrator-managed
bootstrap step.

GitHub cannot send a webhook to the local-only `jenkins.localhost` hostname.
Webhook-driven builds need a public endpoint or a tunnel. The old Compose
Jenkins remains running; choose one instance as the active webhook receiver to
avoid duplicate builds if both endpoints are registered.
