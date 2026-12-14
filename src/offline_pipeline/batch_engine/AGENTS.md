# Repository Guidelines

## Module Purpose and Layout

`src/offline_pipeline/batch_engine/` implements the offline NYC Taxi pipeline: website Parquet data → MinIO Bronze (`data-lake`) → preprocessing Parquet and validated Parquet in MinIO (`data-warehouse`) → monthly zone aggregates in PostgreSQL. Keep shared code in `commons/` and `configs/`; storage clients and DDL belong in `database/`; taxi-specific preprocessing and validation entry points belong in `preprocess/` and `validate/`; dashboard aggregation and its PostgreSQL sink belong in `dashboard/`.

## Development Commands

From the repository root, install the Spark Connect client and Airflow dependencies with `uv sync --extra batch --extra orchestrator` and build the Python-only image used by Airflow with `docker build -f src/offline_pipeline/batch_engine/Dockerfile -t doan-batch_processor:latest .`. Run pipeline stages from this directory as modules, for example:

```bash
uv run -m ingest.ingest
uv run -m preprocess.green_taxi
uv run -m validate.green_taxi
uv run -m database.dashboard_client
uv run -m dashboard.dashboard
```

Start the Kubernetes Spark Operator, cluster, Connect server, and dependencies before integration work; see `helm/spark-kubernetes-operator/README.md`. In-cluster clients use `SPARK_REMOTE=sc://spark-connect.computing-ns.svc.cluster.local:15002`; workstation clients can use `sc://localhost:15002` while `kubectl -n computing-ns port-forward service/spark-connect 15002:15002` is active. Spark runtime settings, MinIO credentials, and connector JARs are configured on the Connect server. Configure credentials, source type, and ingestion month through `.env`/environment variables; do not hardcode secrets.

## Coding and Data Contracts

Use four-space Python indentation, `snake_case` names, and PySpark built-in expressions rather than UDFs. Preserve idempotent upload and partition behavior so Airflow retries are safe. Preprocessing and validation outputs are Parquet on MinIO; only `dashboard/` writes feature rows to PostgreSQL. The dashboard table is monthly range-partitioned by `report_month`. Maintain schema names, timestamp normalization, and valid-record filters across all taxi types. Put DDL changes under `database/sql/` and update every affected reader/writer together.

## Validation and Changes

No automated unit-test suite is configured. Validate an affected stage against the Compose stack, then inspect MinIO Parquet objects, PostgreSQL partitions, and task logs as applicable. Add focused `test_*.py` tests when extracting logic that can run without Spark infrastructure. Keep commits scoped with concise prefixes such as `feat:`, `fix:`, or `docs:`; describe schema, data-quality, or service prerequisites in pull requests. Never commit credentials, downloaded data, or `assets/volumes/`.
