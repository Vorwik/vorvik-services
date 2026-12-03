# Shared local-dev image used by docker-compose.yml to run all 7 microservices + Celery
# in separate containers without 8x parallel build memory spikes on laptops.
# (Production CI/CD and Kubernetes use infra/docker/service.Dockerfile per service.)
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential libpq-dev curl \
    && rm -rf /var/lib/apt/lists/*

COPY packages/vorvik-shared /app/packages/vorvik-shared
RUN pip install --no-cache-dir --retries 10 --timeout 60 -e /app/packages/vorvik-shared

COPY alembic.ini /app/alembic.ini
COPY migrations /app/migrations
COPY services /app/services
