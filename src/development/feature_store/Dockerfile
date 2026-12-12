FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    "feast[postgres,redis,trino]>=0.47.0" "psycopg[binary]>=3.2" "grpcio>=1.60"

COPY src/development/feature_store/feature_repo/ /app/feature_repo/

ENV PYTHONPATH=/app
WORKDIR /app/feature_repo
