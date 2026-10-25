#!/bin/sh
set -eu

until python - <<'PY'
import os
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

url = URL.create(
    "postgresql+psycopg2",
    username=os.environ["DATAMART_USER"],
    password=os.environ["DATAMART_PASSWORD"],
    host=os.environ["DATAMART_HOST"],
    port=int(os.environ["DATAMART_PORT"]),
    database=os.environ["DATAMART_DB"],
)
create_engine(url).connect().close()
PY
do
  echo "Waiting for datamart_db..."
  sleep 3
done

superset db upgrade
superset init
python /app/pythonpath_docker/provision_dashboard.py
exec /app/docker/entrypoints/run-server.sh
