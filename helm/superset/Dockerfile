FROM apache/superset:6.0.0

USER root
RUN uv pip install --python /app/.venv/bin/python psycopg2-binary trino statsd
COPY src/development/dashboard/provision_dashboard.py /app/provision_dashboard.py
COPY helm/superset/bootstrap_superset_k8s.sh /app/docker/bootstrap_superset_k8s.sh
USER superset
