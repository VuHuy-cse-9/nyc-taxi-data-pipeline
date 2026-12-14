# Harbor proxy for local k3d

Use the `image-registry` release and `values-k3d.yaml` for the shared ClusterIP
service. Follow `README.md` to set up the registry hostname for pods and k3d
nodes. Coordinate K3s restarts because they interrupt local workloads.

When Harbor moves, update the upstream host in the proxy values. Workload
namespaces need their own `harbor-image-pull` Secret keyed to the registry
hostname. Do not commit registry credentials.
