FROM apache/spark:4.0.2-java21

USER root

# Copy uv binary
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

# Install system deps including curl
RUN apt-get update && apt-get install -y git curl && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY src/offline_pipeline/batch_engine/ .
COPY assets/jars/spark/ /app/jars/
COPY pyproject.toml .

# For faster installation
COPY .venv .

RUN uv sync --extra spark

CMD sleep infinity
