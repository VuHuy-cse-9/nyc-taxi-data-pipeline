FROM python:3.11-slim

WORKDIR /app

# Install system dependencies
RUN pip install --no-cache-dir \
    "feast[postgres,redis]>=0.47.0" \
    "fastapi>=0.115" "uvicorn[standard]>=0.30" \
    "pandas>=2.2" "psycopg[binary]>=3.2" \
    "scikit-learn>=1.4" "joblib>=1.3"
COPY src/development/feature_store/feature_repo/ /app/feature_repo/
COPY src/development/feature_store/app.py /app/app.py
COPY src/development/feature_store/scripts/ /app/scripts/
COPY src/development/feature_store/models/ /app/models/
ENV PYTHONPATH=/app FEAST_REPO_PATH=/app/feature_repo
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
