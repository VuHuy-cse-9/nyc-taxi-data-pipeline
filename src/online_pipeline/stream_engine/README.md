# Guide

The `flink-job-init` service in `local/docker-compose.stream.yaml` waits for the
JobManager and a TaskManager, packages the Python dependencies, then submits
three source preprocessing jobs followed by the online feature job. Start the
streaming stack with:

```bash
docker compose --project-directory . -f local/docker-compose.stream.yaml up -d
```

The source jobs validate required trip fields and write normalized records to
`clean.fhvhv_taxi`, `clean.green_taxi`, and `clean.yellow_taxi`. The feature job
consumes those topics and writes its output to `online-feature`. The init
container checks each Flink job name, so it can be rerun without duplicating
active jobs. The clean topics use keyed upsert records to preserve Debezium
updates and deletes; Compose creates the topics before starting the feature
consumer. To submit an individual job manually from this directory, run:

```bash
zip -r deps.zip parsers preprocess jobs schemas.py online_feat.py jar_paths.py
flink run -d -m localhost:8090 -Dpipeline.name="Preprocess Green Taxi" \
  -py jobs/preprocess_green.py --pyFiles deps.zip
```

Use `jobs/preprocess_fhvhv.py`, `jobs/preprocess_yellow.py`, or `main.py` for
the other jobs, with unique `pipeline.name` values matching their names in
`submit-job.sh`.

--- IGNORE ---
broker:29092 -> broker:29092
