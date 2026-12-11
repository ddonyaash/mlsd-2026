# Один образ для gateway, stream-worker, model-host, trainer, monitor.
FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app
WORKDIR /app
COPY requirements.lock /app/requirements.lock
RUN pip install --no-cache-dir -r /app/requirements.lock
COPY app/hw6 /app/hw6
COPY config/policy.json /app/config/policy.json
COPY manifest.json /app/manifest.json
