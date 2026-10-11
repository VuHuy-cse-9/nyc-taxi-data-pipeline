# Guide

The `flink-job-init` service in `docker-compose.stream.yaml` waits for the
JobManager and a TaskManager, packages the Python dependencies, and submits the
job in detached mode. Start the streaming stack with:

```bash
docker compose -f docker-compose.stream.yaml up -d
```

The init container skips submission when the Flink cluster already has an
active job. To submit manually, from this directory run:

```bash
zip -r deps.zip parsers preprocess schemas.py online_feat.py jar_paths.py
flink run -m localhost:8090 -py main.py --pyFiles deps.zip
```

--- IGNORE ---
broker:29092 -> broker:29092
