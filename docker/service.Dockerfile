FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential libpq-dev curl \
    && rm -rf /var/lib/apt/lists/*

# Install shared kernel package first for layer caching
COPY packages/vorvik-shared /app/packages/vorvik-shared
RUN pip install --no-cache-dir --retries 10 --timeout 60 -e /app/packages/vorvik-shared

COPY alembic.ini /app/alembic.ini
COPY migrations /app/migrations

# Install target microservice
ARG SERVICE_DIR
COPY services/${SERVICE_DIR} /app/service
WORKDIR /app/service

RUN if [ -f pyproject.toml ]; then pip install --no-cache-dir -e .; fi

EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
