#!/bin/sh
set -eu

until python - <<'PY'
import os
from trino.dbapi import connect

connection = connect(
    host=os.environ["TRINO_HOST"],
    port=int(os.environ["TRINO_PORT"]),
    user=os.environ["TRINO_USERNAME"],
)
connection.cursor().execute("SELECT 1").fetchone()
connection.close()
PY
do
  echo "Waiting for Trino..."
  sleep 3
done

superset db upgrade
superset init
python /app/pythonpath_docker/provision_dashboard.py
exec /app/docker/entrypoints/run-server.sh
