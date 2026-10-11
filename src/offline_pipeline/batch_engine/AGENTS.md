# Repository Guidelines

## Module Purpose and Layout

`src/offline_pipeline/batch_engine/` implements the offline NYC Taxi pipeline: website Parquet data → MinIO Bronze (`data-lake`) → preprocessing Delta and validated Parquet in MinIO (`data-warehouse`) → monthly zone aggregates in PostgreSQL. Keep shared code in `commons/` and `configs/`; storage clients and DDL belong in `database/`; taxi-specific preprocessing and validation entry points belong in `preprocess/` and `validate/`; dashboard aggregation and its PostgreSQL sink belong in `dashboard/`.

## Development Commands

From the repository root, install Spark dependencies with `uv sync --extra spark` and build the image used by Airflow with `docker build -f src/offline_pipeline/batch_engine/Dockerfile -t doan-batch_processor:latest .`. Run pipeline stages from this directory as modules, for example:

```bash
uv run -m ingest.ingest
uv run -m preprocess.green_taxi
uv run -m validate.green_taxi
uv run -m database.dashboard_client
uv run -m dashboard.dashboard
```

The offline Compose stack must be running before integration work. Configure endpoints, credentials, source type, and ingestion month through `.env`/environment variables; do not hardcode local hostnames or secrets.

## Coding and Data Contracts

Use four-space Python indentation, `snake_case` names, and PySpark built-in expressions rather than UDFs. Preserve idempotent upload and partition behavior so Airflow retries are safe. Preprocessing output is Delta on MinIO; validation output is Parquet on MinIO; only `dashboard/` writes feature rows to PostgreSQL. The dashboard table is monthly range-partitioned by `report_month`. Maintain schema names, timestamp normalization, and valid-record filters across all taxi types. Put DDL changes under `database/sql/` and update every affected reader/writer together.

## Validation and Changes

No automated unit-test suite is configured. Validate an affected stage against the Compose stack, then inspect MinIO objects, Delta output, PostgreSQL partitions, and task logs as applicable. Add focused `test_*.py` tests when extracting logic that can run without Spark infrastructure. Keep commits scoped with concise prefixes such as `feat:`, `fix:`, or `docs:`; describe schema, data-quality, or service prerequisites in pull requests. Never commit credentials, downloaded data, or `assets/volumes/`.
