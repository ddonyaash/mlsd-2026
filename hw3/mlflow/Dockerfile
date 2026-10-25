FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
# SQLAlchemy 2.1 несовместима с MLflow 2.22.0 (нет FallbackAsyncAdaptedQueuePool): фиксируем 2.0.x.
RUN pip install --no-cache-dir \
    mlflow==2.22.0 boto3==1.36.3 \
    sqlalchemy==2.0.55 alembic==1.20.1 \
    numpy==1.26.4 pandas==2.1.4 scipy==1.14.1 scikit-learn==1.5.2 pyarrow==19.0.0
RUN mkdir -p /mlflow-data
WORKDIR /mlflow-data
