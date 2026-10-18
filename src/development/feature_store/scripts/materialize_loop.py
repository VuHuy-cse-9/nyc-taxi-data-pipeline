"""Periodically refresh the Feast online store from PostgreSQL aggregates."""

import os
import subprocess
import time
from datetime import datetime, timedelta, timezone


def main() -> None:
    repo = os.environ.get("FEAST_REPO_PATH", "/app/feature_repo")
    interval = int(os.getenv("FEAST_MATERIALIZE_INTERVAL_SECONDS", "60"))
    while True:
        end = datetime.now(timezone.utc)
        start = end - timedelta(days=365)
        try:
            subprocess.run(
                ["feast", "materialize", start.isoformat(), end.isoformat()],
                cwd=repo,
                check=True,
            )
        except subprocess.CalledProcessError:
            # Keep retrying if PostgreSQL is restarting or temporarily unavailable.
            pass
        time.sleep(interval)


if __name__ == "__main__":
    main()
