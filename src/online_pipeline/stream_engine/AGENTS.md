# Repository Guidelines

## Module Purpose and Layout

`src/online_pipeline/stream_engine/` computes near-real-time taxi features from Debezium CDC events. Parsers in `parsers/` convert source-specific Kafka payloads into Flink tables; `preprocess/` aligns the taxi schemas; `online_feat.py` computes windowed metrics; and `schemas.py` defines source and sink DDL. `main.py` orchestrates the complete Flink job. Keep Green, Yellow, and FHVHV paths aligned whenever their shared schema changes.

## Development Commands

Install the streaming environment from the repository root with `uv sync --extra stream`. Start Kafka, Debezium, Connect, and Flink using `docker compose --project-directory . -f local/docker-compose.stream.yaml up -d`. From this directory, package submitted dependencies and run the job:

```bash
zip -r deps.zip parsers preprocess schemas.py online_feat.py jar_paths.py
flink run -m localhost:8090 -py main.py --pyFiles deps.zip
```

Regenerate `deps.zip` whenever imported modules change; its contents must match the imports used by `main.py`.

## Streaming and Schema Conventions

Use four-space indentation and `snake_case` names. Prefer PyFlink Table API expressions over Python UDFs. Preserve CDC-topic formats, Kafka table options, event-time columns, watermarks, and the schema/payload envelope expected by Kafka Connect. Any field added to online features must be represented consistently in preprocessing, joins, sink DDL, payload construction, and downstream connector configuration. Avoid changing window size, slide interval, topic names, or timezone configuration without documenting the operational impact.

## Validation and Changes

There is no automated test suite. Validate changes against the streaming Compose stack: inspect Flink job status/logs, confirm source topic consumption, and verify correctly shaped records reach `online-feature` and its sink. Test malformed or missing CDC fields when modifying parsers. Keep commits narrow (`feat:`, `fix:`, `docs:`) and explain topic/schema compatibility or required connector restarts in pull requests. Do not commit credentials or generated local data.
