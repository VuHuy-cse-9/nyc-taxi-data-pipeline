FROM python:3.11-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

COPY src/offline_pipeline/batch_engine/ .
COPY pyproject.toml uv.lock ./

RUN uv sync --extra batch --extra orchestrator

CMD sleep infinity
