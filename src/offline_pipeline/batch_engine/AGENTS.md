# Repository Guidelines

## Module Purpose and Layout

`src/offline_pipeline/batch_engine/` implements the offline NYC Taxi pipeline: website Parquet data → MinIO Bronze (`data-lake`) → Delta Silver (`data-warehouse`) → partitioned PostgreSQL Gold tables. Keep shared code in `commons/` and `configs/`; storage clients and DDL belong in `database/`; taxi-specific transformations belong in matching `datawarehouse/` and `datamart/` modules. Preserve parallel `green_taxi.py`, `yellow_taxi.py`, and `fhvhv.py` implementations.

## Development Commands

From the repository root, install Spark dependencies with `uv sync --extra spark` and build the image used by Airflow with `docker build -f src/offline_pipeline/batch_engine/Dockerfile -t doan-batch_processor:latest .`. Run pipeline stages from this directory as modules, for example:

```bash
uv run -m ingest.ingest
uv run -m datawarehouse.green_taxi
uv run -m database.datamart_client
uv run -m datamart.green_taxi
```

The offline Compose stack must be running before integration work. Configure endpoints, credentials, source type, and ingestion month through `.env`/environment variables; do not hardcode local hostnames or secrets.

## Coding and Data Contracts

Use four-space Python indentation, `snake_case` names, and PySpark built-in expressions rather than UDFs. Preserve idempotent upload and partition behavior so Airflow retries are safe. Warehouse output is Delta on MinIO; datamart tables are monthly range-partitioned by `pickup_datetime`. Maintain schema names, timestamp normalization, and valid-record filters across all taxi types. Put DDL changes under `database/sql/` and update every affected reader/writer together.

## Validation and Changes

No automated unit-test suite is configured. Validate an affected stage against the Compose stack, then inspect MinIO objects, Delta output, PostgreSQL partitions, and task logs as applicable. Add focused `test_*.py` tests when extracting logic that can run without Spark infrastructure. Keep commits scoped with concise prefixes such as `feat:`, `fix:`, or `docs:`; describe schema, data-quality, or service prerequisites in pull requests. Never commit credentials, downloaded data, or `assets/volumes/`.
