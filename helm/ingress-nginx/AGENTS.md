# Shared ingress-nginx controller

This upstream chart provides the single ingress controller for local k3d.
Release `nginx-ingress` currently lives in namespace `default`; the controller
resources are placed in `nginx-ingress`. Its `nginx` IngressClass is shared by
Airflow, Jenkins, Grafana, Kibana, Superset, Flink, Confluent, and other apps.

The k3d load balancer maps host port 8080 to the ingress HTTP NodePort. Local
web UIs therefore use `http://<service>.localhost:8080`. Preserve the chart's
class name `nginx`, namespace override, service NodePort, and k3d port mapping
when updating values. Kafka's binary protocol is exposed separately using the
chart's TCP-services ConfigMap on port/NodePort `30092`; it does not use an HTTP
Ingress resource.

```bash
kubectl config current-context
helm upgrade --install nginx-ingress helm/ingress-nginx \
  -n default -f helm/ingress-nginx/values.yaml --wait --timeout 10m
kubectl get ingressclass nginx
kubectl get pods,svc -n nginx-ingress
```

Do not deploy a second controller for an application. Keep app ingresses on
`ingressClassName: nginx`. Review admission webhook and service changes because
they affect every local ingress. The hostnames are local development routes,
not public DNS names.
