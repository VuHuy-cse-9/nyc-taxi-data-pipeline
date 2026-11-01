"""Wait for the offline database and register Feast definitions."""

import os
import subprocess
import time

import psycopg


def wait_for_datamart() -> None:
    connection = {
        "host": os.environ["DATAMART_ENDPOINT"],
        "port": int(os.environ["DATAMART_PORT"]),
        "dbname": os.environ["DATAMART_DB"],
        "user": os.environ["DATAMART_USER"],
        "password": os.environ["DATAMART_PASSWORD"],
        "connect_timeout": 3,
    }
    for attempt in range(60):
        try:
            with psycopg.connect(**connection) as conn:
                conn.execute("SELECT 1 FROM public.online_feature LIMIT 1")
            return
        except psycopg.Error as exc:
            if attempt == 59:
                raise RuntimeError("Datamart is unavailable or online_feature is missing") from exc
            time.sleep(5)


def main() -> None:
    wait_for_datamart()
    repo = os.environ.get("FEAST_REPO_PATH", "/app/feature_repo")
    subprocess.run(["feast", "apply"], cwd=repo, check=True)
if __name__ == "__main__":
    main()
