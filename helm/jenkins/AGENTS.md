# Jenkins on local k3d

This is the upstream Jenkins chart pinned at 5.13.3 with local settings in
`values-k3d.yaml`. The running release is `jenkins` in namespace `jenkins`.
The controller uses a persistent 8Gi `local-path` PVC and the copied Compose
JENKINS_HOME; Kubernetes build agents use the `build-agent-group` label.

## Access and registry

- URL: `http://jenkins.localhost:8080/` through the shared `nginx` IngressClass.
- Agent image: Harbor project `nyc-data-platform`, currently tag `2.590`.
- Agents need the `harbor-image-pull` secret; Docker-in-Docker is a privileged
  sidecar using the host's Harbor registry.
- Local Jenkins cannot receive GitHub webhooks directly; do not register both
  local and Compose endpoints as active receivers for the same jobs.

Use `K3D.md` for image builds, Harbor setup, and migration details. Deploy or
update from the repository root:

```bash
kubectl config current-context
helm upgrade --install jenkins helm/jenkins -n jenkins --create-namespace \
  -f helm/jenkins/values-k3d.yaml --wait --timeout 10m
kubectl get pods,ingress,pvc -n jenkins
```

Do not replace the persisted home or rotate chart credentials without checking
the migration notes. Keep chart selectors and the Jenkins agent label aligned
with the repository Jenkinsfiles.
