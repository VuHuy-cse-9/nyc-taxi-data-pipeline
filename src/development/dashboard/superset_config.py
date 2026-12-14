import os
from sqlalchemy.engine import URL


SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = URL.create(
    "postgresql+psycopg2",
    username=os.environ["SUPERSET_METADATA_DB_USER"],
    password=os.environ["SUPERSET_METADATA_DB_PASSWORD"],
    host=os.environ["SUPERSET_METADATA_DB_HOST"],
    port=int(os.environ["SUPERSET_METADATA_DB_PORT"]),
    database=os.environ["SUPERSET_METADATA_DB_NAME"],
).render_as_string(hide_password=False)
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False
SUPERSET_WEBSERVER_PORT = 8088
FEATURE_FLAGS = {
    "DASHBOARD_NATIVE_FILTERS": True,
    "DASHBOARD_CROSS_FILTERS": True,
}
