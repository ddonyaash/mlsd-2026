# Design: HW3 — эталонная реализация

## Статус и назначение

Этот документ — **нормативная эталонная реализация** изменения `hw3-temporal-model`. Проект по ней собран,
прошёл закрытую проверку HW3 и зачтён (коммит `ee51a9c`). Требования в `specs/` описывают поведение и форматы;
этот документ фиксирует точное содержимое каждого файла, которое этому поведению соответствует.

Правило для исполнителя: каждый файл из раздела «Файлы проекта» создаётся в каталоге `hw3/` **побайтно**, как
показан (путь — относительно `hw3/`). Ничего не переименовывать, не «улучшать», не заменять версии и digest-ы,
не добавлять сервисы, не переносить код в другие модули. Если требование в `specs/` и файл ниже кажутся
расходящимися, верен файл ниже: он проверен на реальном прогоне.

## Ключевые решения (почему именно так)

- **Без портов на хост, вход только `/input:ro`.** Checker запускает проект со своим `--project-name` и
  каталогом входа через переменную `HW3_INPUT_DIR`; опубликованные порты и записываемые bind mount-ы запрещены.
- **Healthcheck SeaweedFS обращается к `127.0.0.1`, не к `localhost`.** В образе SeaweedFS `wget` из busybox
  берёт первый адрес резолва (`::1`), а S3-порт слушает только IPv4 — с `localhost` контейнер никогда не станет healthy.
- **MLflow-сервер с `sqlalchemy==2.0.55` и `alembic==1.20.1`.** SQLAlchemy 2.1 убрала `FallbackAsyncAdaptedQueuePool`,
  и MLflow 2.22.0 падает при старте; все зависимости образа MLflow закреплены `mlflow/requirements.txt`.
- **`SPARK_DAEMON_MEMORY`, а не `-Xmx` в `SPARK_*_OPTS`.** Spark запрещает `-Xmx` в `SPARK_MASTER_OPTS`.
- **boto3: `Connection: close` после каждого `PutObject` и контрольные суммы `when_required`.** SeaweedFS подвешивает
  запрос, идущий по тому же соединению после PUT с пустым телом.
- **После записи Spark удаляются `_SUCCESS` и ключи-«каталоги».** В `examples/<split>/` остаются только `.parquet`.
- **`random_state=2026` у каждого компонента, который его поддерживает, включая `DummyClassifier`.**
- **MLflow: в каждом child `validation_metrics.json` содержит одну запись своего кандидата** (форма канонического
  файла: `contract_version`, `execution_id`, `records` из одной записи). Таблица целиком нарушает проверку формы.
- **MLflow-скаляры строго по контракту:** у parent только `test.<role>.<group>.<log_loss|roc_auc>` для определённых
  значений; у child — `validation.candidate.all.<metric>` и `validation.<metric>`; test-скаляров у child нет.
- **Повтор задач (clear task instances) того же `execution_id` переиспользует те же MLflow run ID** и заменяет
  артефакты; новый `execution_id` создаёт новые run.
- **Сборка без BuildKit.** Нет heredoc, `RUN --mount`, `COPY --link`, `# syntax`; checker собирает classic builder-ом.

## Файлы проекта

### `hw3/compose.yaml`

````yaml
name: hw3

x-airflow-env: &airflow-env
  AIRFLOW__CORE__EXECUTOR: LocalExecutor
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
  AIRFLOW__CORE__LOAD_EXAMPLES: "false"
  AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "false"
  AIRFLOW__CORE__PARALLELISM: "2"
  AIRFLOW__CORE__DAGBAG_IMPORT_TIMEOUT: "60"
  AIRFLOW__SCHEDULER__PARSING_PROCESSES: "1"
  AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK: "true"
  AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL: "10"
  AIRFLOW__WEBSERVER__WORKERS: "1"
  AIRFLOW__WEBSERVER__SECRET_KEY: hw3-local-secret
  AIRFLOW__API__AUTH_BACKENDS: airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session
  SCARF_ANALYTICS: "false"
  DO_NOT_TRACK: "1"
  # Локальные учётные данные фиксированы контрактом HW3 (TECHNICAL.md, раздел 2).
  S3_ENDPOINT: http://seaweedfs:8333
  S3_ACCESS_KEY: local-hw3
  S3_SECRET_KEY: local-hw3-only
  AWS_ACCESS_KEY_ID: local-hw3
  AWS_SECRET_ACCESS_KEY: local-hw3-only
  AWS_DEFAULT_REGION: us-east-1
  AWS_EC2_METADATA_DISABLED: "true"
  MLFLOW_TRACKING_URI: http://mlflow:5000
  SPARK_MASTER_URL: spark://spark-master:7077
  SPARK_DRIVER_HOST: airflow-scheduler
  # Один поток численных библиотек: требование воспроизводимости (раздел 4 контракта).
  OMP_NUM_THREADS: "1"
  OPENBLAS_NUM_THREADS: "1"
  MKL_NUM_THREADS: "1"

x-airflow-mounts: &airflow-mounts
  - ./airflow/dags:/opt/airflow/dags:ro
  - ./src:/opt/hw3/src:ro
  - ./config:/opt/hw3/config:ro
  - ./requirements.lock:/opt/hw3/requirements.lock:ro
  - ${HW3_INPUT_DIR:-./data}:/input:ro
  - airflow-logs:/opt/airflow/logs

services:
  postgres:
    image: postgres:16.6-bookworm@sha256:557fea37a744d5f4c8faab304b0a90858b53ab119735a88c131fd19dab802f36
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    volumes:
      - postgres-data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U airflow -d airflow"]
      interval: 5s
      timeout: 5s
      retries: 20

  seaweedfs:
    image: chrislusf/seaweedfs:4.48@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d
    command: server -dir=/data -s3 -s3.port=8333 -master.volumeSizeLimitMB=128 -volume.max=20
    environment:
      AWS_ACCESS_KEY_ID: local-hw3
      AWS_SECRET_ACCESS_KEY: local-hw3-only
    volumes:
      - seaweedfs-data:/data
    healthcheck:
      # 127.0.0.1, а не localhost: busybox wget берёт первый адрес из резолва,
      # а S3-порт SeaweedFS слушает только IPv4.
      test: ["CMD-SHELL", "wget -S -O /dev/null http://127.0.0.1:8333/ 2>&1 | grep -q 'HTTP/'"]
      interval: 5s
      timeout: 5s
      retries: 30
      start_period: 10s

  mlflow:
    build: ./mlflow
    command:
      - mlflow
      - server
      - --host
      - 0.0.0.0
      - --port
      - "5000"
      - --workers
      - "2"
      - --backend-store-uri
      - sqlite:////mlflow-data/mlflow.db
      - --artifacts-destination
      - s3://hw3/mlflow-artifacts
      - --serve-artifacts
    environment:
      MLFLOW_S3_ENDPOINT_URL: http://seaweedfs:8333
      AWS_ACCESS_KEY_ID: local-hw3
      AWS_SECRET_ACCESS_KEY: local-hw3-only
      AWS_DEFAULT_REGION: us-east-1
      AWS_EC2_METADATA_DISABLED: "true"
    volumes:
      - mlflow-data:/mlflow-data
    depends_on:
      seaweedfs:
        condition: service_healthy
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:5000/health', timeout=3)"]
      interval: 5s
      timeout: 5s
      retries: 30
      start_period: 10s

  airflow-init:
    build: ./airflow
    environment:
      <<: *airflow-env
    volumes: *airflow-mounts
    depends_on:
      postgres:
        condition: service_healthy
      seaweedfs:
        condition: service_healthy
    command:
      - bash
      - -c
      - |
        airflow db migrate &&
        (airflow users create --username hw3 --password local-hw3-only \
          --firstname Local --lastname Admin --role Admin --email hw3@example.com || true) &&
        python -m hw3.bootstrap

  airflow-webserver:
    build: ./airflow
    command: webserver
    environment:
      <<: *airflow-env
    volumes: *airflow-mounts
    depends_on:
      postgres:
        condition: service_healthy
      airflow-init:
        condition: service_completed_successfully
    healthcheck:
      test: ["CMD-SHELL", "curl --fail http://127.0.0.1:8080/health"]
      interval: 10s
      timeout: 10s
      retries: 12
      start_period: 30s

  airflow-scheduler:
    build: ./airflow
    command: scheduler
    environment:
      <<: *airflow-env
    volumes: *airflow-mounts
    depends_on:
      postgres:
        condition: service_healthy
      airflow-init:
        condition: service_completed_successfully
      spark-worker:
        condition: service_healthy
      seaweedfs:
        condition: service_healthy
      mlflow:
        condition: service_healthy
    healthcheck:
      test: ["CMD-SHELL", "curl --fail http://127.0.0.1:8974/health"]
      interval: 10s
      timeout: 10s
      retries: 12
      start_period: 30s

  spark-master:
    build: ./spark
    command:
      - spark-class
      - org.apache.spark.deploy.master.Master
      - --host
      - spark-master
      - --port
      - "7077"
      - --webui-port
      - "8080"
    environment:
      SPARK_DAEMON_MEMORY: 512m
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/json/', timeout=3)"]
      interval: 5s
      timeout: 5s
      retries: 20
      start_period: 10s

  spark-worker:
    build: ./spark
    command:
      - spark-class
      - org.apache.spark.deploy.worker.Worker
      - --cores
      - "2"
      - --memory
      - 3g
      - --work-dir
      - /opt/spark-work
      - spark://spark-master:7077
    environment:
      SPARK_DAEMON_MEMORY: 512m
    volumes:
      - ${HW3_INPUT_DIR:-./data}:/input:ro
    depends_on:
      spark-master:
        condition: service_healthy
    healthcheck:
      test:
        - CMD
        - python
        - -c
        - "import json,urllib.request as u; d=json.load(u.urlopen('http://spark-master:8080/json/', timeout=3)); raise SystemExit(0 if any(w['state']=='ALIVE' for w in d['workers']) else 1)"
      interval: 5s
      timeout: 5s
      retries: 30
      start_period: 10s

volumes:
  postgres-data:
  airflow-logs:
  seaweedfs-data:
  mlflow-data:
````

### `hw3/airflow/Dockerfile`

````dockerfile
FROM eclipse-temurin:17-jre-jammy@sha256:8993f1aed8b25fcea7a7047a7949c1866fa558fc6830d938c22c4f13b26be9d7 AS java
FROM apache/airflow:2.10.5-python3.12@sha256:6499a680a93463846d3a6be980e85d601dc97b0d81e82eed9ef5e5cb9da31b79
USER root
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
ENV SPARK_HOME=/home/airflow/.local/lib/python3.12/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=python3
ENV PYTHONPATH=/opt/hw3/src
# S3A-коннектор: версии совпадают с Hadoop 3.3.4 внутри pyspark 3.5.4.
# Скачивается только при сборке: во время работы проекта сети нет.
RUN test -d "${SPARK_HOME}/jars" \
    && curl -fsSL -o "${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar" \
       https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -fsSL -o "${SPARK_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar" \
       https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    && test -s "${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar" \
    && test -s "${SPARK_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar"
````

### `hw3/airflow/requirements.txt`

````text
apache-airflow==2.10.5
pyspark==3.5.4
mlflow==2.22.0
scikit-learn==1.5.2
numpy==1.26.4
scipy==1.14.1
pandas==2.1.4
pyarrow==19.0.0
joblib==1.4.2
boto3==1.36.3
````

### `hw3/spark/Dockerfile`

````dockerfile
FROM eclipse-temurin:17-jre-jammy@sha256:8993f1aed8b25fcea7a7047a7949c1866fa558fc6830d938c22c4f13b26be9d7 AS java
FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl procps tini \
    && rm -rf /var/lib/apt/lists/*
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV PYSPARK_PYTHON=python3
RUN test -d "${SPARK_HOME}/jars" \
    && curl -fsSL -o "${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar" \
       https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    && curl -fsSL -o "${SPARK_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar" \
       https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    && test -s "${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar" \
    && test -s "${SPARK_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar"
RUN useradd --create-home --uid 1000 spark && mkdir -p /opt/spark-work && chown spark /opt/spark-work
USER spark
WORKDIR /home/spark
ENTRYPOINT ["tini", "--"]
````

### `hw3/spark/requirements.txt`

````text
pyspark==3.5.4
````

### `hw3/mlflow/Dockerfile`

````dockerfile
FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
RUN mkdir -p /mlflow-data
WORKDIR /mlflow-data
````

### `hw3/mlflow/requirements.txt`

````text
alembic==1.20.1
annotated-doc==0.0.5
annotated-types==0.8.0
anyio==4.15.1
blinker==1.9.0
boto3==1.36.3
botocore==1.36.26
cachetools==5.5.2
certifi==2026.10.23
cffi==2.1.1
charset-normalizer==3.5.2
click==8.5.0
cloudpickle==3.1.2
contourpy==1.3.3
cryptography==50.0.2
cycler==0.12.1
databricks-sdk==0.157.0
docker==7.2.0
fastapi==0.162.0
Flask==3.1.3
fonttools==4.67.0
gitdb==4.0.12
GitPython==3.2.1
google-auth==2.62.0
graphene==3.4.3
graphql-core==3.2.13
graphql-relay==3.2.0
greenlet==3.5.6
gunicorn==23.0.0
h11==0.16.0
idna==3.20
importlib_metadata==8.9.0
itsdangerous==2.2.0
Jinja2==3.1.6
jmespath==1.1.0
joblib==1.6.0
kiwisolver==1.5.1
Mako==1.4.3
Markdown==3.11.2
MarkupSafe==3.0.4
matplotlib==3.11.2
mlflow==2.22.0
mlflow-skinny==2.22.0
numpy==1.26.4
opentelemetry-api==1.45.1
opentelemetry-sdk==1.45.1
opentelemetry-semantic-conventions==0.66b1
packaging==24.2
pandas==2.1.4
pillow==13.0.0
protobuf==6.33.6
pyarrow==19.0.0
pyasn1==0.6.4
pyasn1_modules==0.4.2
pycparser==3.12
pydantic==2.14.1
pydantic_core==2.50.1
pyparsing==3.3.3
python-dateutil==2.9.0.post0
pytz==2026.5
PyYAML==6.0.3
requests==2.34.2
s3transfer==0.11.3
scikit-learn==1.5.2
scipy==1.14.1
six==1.17.0
smmap==5.0.3
SQLAlchemy==2.0.55
sqlparse==0.6.0
starlette==1.10.0
threadpoolctl==3.7.0
typing-inspection==0.4.4
typing_extensions==4.16.0
tzdata==2026.5
urllib3==2.8.0
uvicorn==0.54.0
Werkzeug==3.1.9
zipp==4.1.2
````

### `hw3/config/candidates.json`

````json
[
  {
    "experiment_id": "constant",
    "family": "constant",
    "preprocessing": [],
    "estimator_params": {}
  },
  {
    "experiment_id": "logistic_scaled_c1",
    "family": "logistic",
    "preprocessing": [
      {"name": "scale", "class": "sklearn.preprocessing.StandardScaler", "params": {}}
    ],
    "estimator_params": {"C": 1.0, "max_iter": 1000}
  },
  {
    "experiment_id": "logistic_log1p_scaled_c1",
    "family": "logistic",
    "preprocessing": [
      {"name": "log1p", "class": "sklearn.preprocessing.FunctionTransformer", "params": {"func": "numpy.log1p"}},
      {"name": "scale", "class": "sklearn.preprocessing.StandardScaler", "params": {}}
    ],
    "estimator_params": {"C": 1.0, "max_iter": 1000}
  },
  {
    "experiment_id": "tree_d3_leaf50",
    "family": "tree",
    "preprocessing": [],
    "estimator_params": {"max_depth": 3, "min_samples_leaf": 50}
  }
]
````

### `hw3/airflow/dags/online_retail_training.py`

````python
"""DAG online_retail_training: stage_input → build_examples → train_select → evaluate → publish."""
from datetime import datetime

from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.python import PythonOperator

from hw3.airflow_tasks import STAGES, run_stage

with DAG(
    dag_id="online_retail_training",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["hw3"],
) as dag:
    chain(
        *[
            PythonOperator(task_id=name, python_callable=run_stage, op_kwargs={"stage": name})
            for name in STAGES
        ]
    )
````

### `hw3/src/hw3/__init__.py`

````python
"""Решение HW3: временные примеры, обучение и выбор модели."""
````

### `hw3/src/hw3/common.py`

````python
"""Общие утилиты HW3: запрос запуска, S3, ошибки стадий."""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

CONTRACT_VERSION = "hw3-temporal-v1"
BUCKET = os.getenv("S3_BUCKET", "hw3")
INPUT_ROOT = Path(os.getenv("HW3_INPUT_ROOT", "/input"))
TS_FORMAT = "%Y-%m-%dT%H:%M:%S"
SPLITS = ("train", "validation", "test")

_EXECUTION_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_GIT_SHA = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
_REQUIRED_KEYS = (
    "contract_version", "execution_id", "submission_sha", "dataset_version",
    "input_path", "input_sha256", "observed_from", "observed_until",
    "history_days", "horizon_days", "snapshots",
)


class StageError(Exception):
    """Понятный отказ стадии: код из раздела 9 контракта и короткое сообщение."""

    def __init__(self, code: str, message: str):
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")


@dataclass(frozen=True)
class RunContext:
    request: dict
    request_bytes: bytes
    request_path: str

    @property
    def execution_id(self) -> str:
        return self.request["execution_id"]

    @property
    def prefix(self) -> str:
        """Каталог результатов этого исполнения в бакете."""
        return f"runs/{self.execution_id}/"

    def export_env(self) -> None:
        """Метаданные запуска для задач (раздел 4 контракта)."""
        os.environ.update(
            HW3_EXECUTION_ID=self.execution_id,
            HW3_SUBMISSION_SHA=self.request["submission_sha"],
            HW3_DATASET_VERSION=self.request["dataset_version"],
            HW3_INPUT_SHA256=self.request["input_sha256"],
        )
        os.environ.setdefault("MLFLOW_TRACKING_URI", "http://mlflow:5000")


def parse_ts(value: object, name: str) -> datetime:
    """Строго `YYYY-MM-DDTHH:MM:SS`, без пояса."""
    if not isinstance(value, str):
        raise StageError("INVALID_REQUEST", f"{name}: ожидается строка")
    try:
        parsed = datetime.strptime(value, TS_FORMAT)
    except ValueError:
        raise StageError("INVALID_REQUEST", f"{name}: формат {TS_FORMAT}") from None
    if parsed.strftime(TS_FORMAT) != value:
        raise StageError("INVALID_REQUEST", f"{name}: формат {TS_FORMAT}")
    return parsed


def validate_request(request: object) -> dict:
    if not isinstance(request, dict):
        raise StageError("INVALID_REQUEST", "запрос должен быть JSON-объектом")
    missing = [key for key in _REQUIRED_KEYS if key not in request]
    if missing:
        raise StageError("INVALID_REQUEST", "нет полей: " + ", ".join(missing))
    if request["contract_version"] != CONTRACT_VERSION:
        raise StageError("INVALID_REQUEST", "contract_version не поддерживается")
    for key in ("execution_id", "submission_sha", "dataset_version", "input_path", "input_sha256"):
        if not isinstance(request[key], str) or not request[key]:
            raise StageError("INVALID_REQUEST", f"{key}: ожидается непустая строка")
    if not _EXECUTION_ID.fullmatch(request["execution_id"]):
        raise StageError("INVALID_REQUEST", "execution_id: допустимы [A-Za-z0-9_-]{1,64}")
    if not _GIT_SHA.fullmatch(request["submission_sha"]):
        raise StageError("INVALID_REQUEST", "submission_sha: ожидается полный SHA")
    if not _SHA256.fullmatch(request["input_sha256"]):
        raise StageError("INVALID_REQUEST", "input_sha256: ожидается 64 hex-символа")
    for key in ("history_days", "horizon_days"):
        value = request[key]
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise StageError("INVALID_REQUEST", f"{key}: ожидается положительное целое")
    start = parse_ts(request["observed_from"], "observed_from")
    end = parse_ts(request["observed_until"], "observed_until")
    if start >= end:
        raise StageError("INVALID_REQUEST", "observed_from должен быть раньше observed_until")
    snapshots = request["snapshots"]
    if not isinstance(snapshots, list) or not snapshots:
        raise StageError("INVALID_REQUEST", "snapshots: ожидается непустой список")
    seen = set()
    for item in snapshots:
        if not isinstance(item, dict) or item.get("split") not in SPLITS:
            raise StageError("INVALID_REQUEST", "snapshots: split из train/validation/test")
        parse_ts(item.get("as_of"), "snapshots.as_of")
        if item["split"] in seen:
            raise StageError("INVALID_REQUEST", "snapshots: split повторяется")
        seen.add(item["split"])
    return request


def load_context(request_path: object, run_id: str) -> RunContext:
    """Читает запрос из /input и сверяет его с dag_run_id."""
    if not isinstance(request_path, str) or not request_path:
        raise StageError("INVALID_REQUEST", "в conf нет request_path")
    root = INPUT_ROOT.resolve()
    try:
        path = Path(request_path).resolve(strict=True)
        path.relative_to(root)
    except (OSError, ValueError):
        raise StageError("INVALID_REQUEST", "request_path должен указывать на файл в /input") from None
    if not path.is_file():
        raise StageError("INVALID_REQUEST", "request_path не файл")
    raw = path.read_bytes()
    try:
        request = json.loads(raw)
    except ValueError:
        raise StageError("INVALID_REQUEST", "запрос не является JSON") from None
    validate_request(request)
    if request["execution_id"] != run_id:
        raise StageError("INVALID_REQUEST", "execution_id не совпадает с dag_run_id")
    return RunContext(request=request, request_bytes=raw, request_path=str(path))


def resolve_input(request: dict) -> Path:
    """Путь к CSV относительно /input; выход за каталог недопустим."""
    root = INPUT_ROOT.resolve()
    try:
        path = (root / request["input_path"]).resolve(strict=True)
        path.relative_to(root)
    except (OSError, ValueError):
        raise StageError("INVALID_REQUEST", "input_path не найден в /input") from None
    if not path.is_file():
        raise StageError("INVALID_REQUEST", "input_path не файл")
    return path


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _close_after_put(params, **_):
    """SeaweedFS подвешивает запрос, идущий по тому же соединению после PUT с пустым телом
    (например, `_SUCCESS`). Закрываем соединение после каждого PutObject."""
    params["headers"]["Connection"] = "close"


def s3_client():
    import boto3
    from botocore.client import Config

    client = boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "local-hw3"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "local-hw3-only"),
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
            # Сторонние S3-хранилища: контрольные суммы только когда их требует API.
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    client.meta.events.register("before-call.s3.PutObject", _close_after_put)
    return client


def delete_prefix(client, prefix: str) -> int:
    """Удаляет все объекты с префиксом; возвращает их число."""
    removed = 0
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for item in page.get("Contents", []):
            client.delete_object(Bucket=BUCKET, Key=item["Key"])
            removed += 1
    return removed


def ensure_bucket(client, attempts: int = 60) -> None:
    """Создаёт бакет, если его нет; ждёт готовности S3."""
    last: Exception | None = None
    for _ in range(attempts):
        try:
            names = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
            if BUCKET not in names:
                client.create_bucket(Bucket=BUCKET)
            return
        except Exception as error:  # noqa: BLE001 - S3 поднимается независимо
            last = error
            time.sleep(2)
    raise RuntimeError(f"S3 недоступен: {last!r}")


def record_failure(client, execution_id: str, stage: str, error: StageError) -> None:
    """Фиксирует `error_code` и короткое `message` отказа (раздел 9 контракта)."""
    body = json.dumps(
        {"contract_version": CONTRACT_VERSION, "execution_id": execution_id,
         "stage": stage, "error_code": error.code, "message": error.message},
        ensure_ascii=False, sort_keys=True,
    ).encode("utf-8")
    client.put_object(
        Bucket=BUCKET, Key=f"runs/{execution_id}/errors/{stage}.json", Body=body,
        ContentType="application/json",
    )


def put_bytes(client, key: str, body: bytes, content_type: str = "application/octet-stream") -> None:
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType=content_type)


def read_parquet_prefix(client, prefix: str):
    """Все `.parquet` под префиксом одной таблицей; None, если файлов нет."""
    import io

    import pyarrow as pa
    import pyarrow.parquet as pq

    keys = sorted(
        item["Key"]
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
        for item in page.get("Contents", [])
        if item["Key"].endswith(".parquet")
    )
    if not keys:
        return None
    tables = [pq.read_table(io.BytesIO(client.get_object(Bucket=BUCKET, Key=k)["Body"].read())) for k in keys]
    return pa.concat_tables(tables)
````

### `hw3/src/hw3/windows.py`

````python
"""Окна снимков: чистая Python-логика без Spark (границы полуоткрытые, календарные дни)."""
from __future__ import annotations

from datetime import datetime, timedelta

from hw3.common import TS_FORMAT, StageError, parse_ts


def fmt(moment: datetime) -> str:
    return moment.strftime(TS_FORMAT)


def build_windows(request: dict) -> list[dict]:
    """Для каждого снимка: история [t-history_days, t), будущее [t, t+horizon_days)."""
    history = timedelta(days=request["history_days"])
    horizon = timedelta(days=request["horizon_days"])
    windows = []
    for snapshot in request["snapshots"]:
        as_of = parse_ts(snapshot["as_of"], "as_of")
        windows.append(
            {
                "split": snapshot["split"],
                "as_of": snapshot["as_of"],
                "history_start": as_of - history,
                "history_end": as_of,
                "future_start": as_of,
                "future_end": as_of + horizon,
            }
        )
    return windows


def ensure_observed(request: dict, windows: list[dict]) -> None:
    """Любое окно должно лежать внутри [observed_from, observed_until)."""
    start = parse_ts(request["observed_from"], "observed_from")
    end = parse_ts(request["observed_until"], "observed_until")
    for window in windows:
        if window["history_start"] < start or window["future_end"] > end:
            raise StageError(
                "INCOMPLETE_OBSERVATION",
                f"окна снимка {window['split']} ({window['as_of']}) выходят за период наблюдения",
            )
````

### `hw3/src/hw3/airflow_tasks.py`

````python
"""Точка входа для задач DAG: читает запрос, вызывает стадию, оформляет отказ."""
from __future__ import annotations

import importlib

STAGES = ("stage_input", "build_examples", "train_select", "evaluate", "publish")


def run_stage(stage: str, **context) -> None:
    from airflow.exceptions import AirflowFailException

    from hw3.common import StageError, load_context, record_failure, s3_client

    conf = context["dag_run"].conf or {}
    run_id = context["run_id"]
    try:
        ctx = load_context(conf.get("request_path"), run_id)
        ctx.export_env()
        try:
            importlib.import_module(f"hw3.{stage}").run(ctx)
        except StageError as error:
            try:
                record_failure(s3_client(), ctx.execution_id, stage, error)
            except Exception as write_error:  # noqa: BLE001 - отказ важнее записи о нём
                print(f"не удалось записать error_code в S3: {write_error!r}")
            raise
    except StageError as error:
        raise AirflowFailException(str(error)) from error
````

### `hw3/src/hw3/bootstrap.py`

````python
"""Разовая подготовка среды: бакет `hw3` (запускается из airflow-init, идемпотентно)."""
from hw3.common import BUCKET, ensure_bucket, s3_client


def main() -> None:
    ensure_bucket(s3_client())
    print(f"bucket {BUCKET} готов")


if __name__ == "__main__":
    main()
````

### `hw3/src/hw3/stage_input.py`

````python
"""Стадия stage_input: проверка хеша входа и точная копия в S3."""
from __future__ import annotations

from hw3.common import (
    BUCKET, RunContext, StageError, delete_prefix, resolve_input, s3_client, sha256_file,
)


def run(ctx: RunContext) -> None:
    client = s3_client()
    source = resolve_input(ctx.request)
    actual = sha256_file(source)
    if actual != ctx.request["input_sha256"]:
        raise StageError(
            "INPUT_HASH_MISMATCH",
            f"SHA-256 входа {actual[:12]}… не совпадает с запросом {ctx.request['input_sha256'][:12]}…",
        )
    # Повтор стадии заменяет результат: сначала убираем прежнее содержимое input/
    # и следы прошлых отказов этого исполнения, затем пишем заново.
    delete_prefix(client, ctx.prefix + "errors/")
    client.delete_object(Bucket=BUCKET, Key=ctx.prefix + "result.json")  # повтор делает прежний ready недействительным
    delete_prefix(client, ctx.prefix + "input/")
    data_key = ctx.prefix + "input/input.csv.gz"
    client.upload_file(str(source), BUCKET, data_key)
    # Запрос сохраняется теми же байтами, что получены от курса.
    client.put_object(
        Bucket=BUCKET, Key=ctx.prefix + "input/request.json", Body=ctx.request_bytes,
        ContentType="application/json",
    )
    head = client.head_object(Bucket=BUCKET, Key=data_key)
    if head["ContentLength"] != source.stat().st_size:
        raise RuntimeError("размер копии входа в S3 не совпадает с исходным")
    print(f"s3://{BUCKET}/{data_key}: {head['ContentLength']} байт, sha256 {actual}")
````

### `hw3/src/hw3/examples_spark.py`

````python
"""Spark-расчёт временных примеров. Весь расчёт — встроенные функции Spark, без UDF и toPandas."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from hw3.windows import fmt

TS_FORMAT_SPARK = "yyyy-MM-dd'T'HH:mm:ss"
EXAMPLE_COLUMNS = [
    "customer_id", "as_of", "order_count", "total_amount",
    "average_order_amount", "label", "split",
]


def read_history(spark, path: str) -> DataFrame:
    """CSV журнала: все поля строками (приведение типов — явно ниже)."""
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")  # описание товара может быть многострочным
        .option("escape", '"')
        .csv(path)
    )


def positive_purchases(raw: DataFrame) -> DataFrame:
    """Положительная покупка: клиент задан, quantity > 0, unit_price > 0, не отмена (`C`)."""
    return (
        raw.select(
            F.col("invoice_id"),
            F.col("customer_id"),
            F.col("quantity").cast("long").alias("quantity"),
            F.col("unit_price").cast("decimal(20,6)").alias("unit_price"),
            F.to_timestamp(F.col("invoice_at"), TS_FORMAT_SPARK).alias("invoice_at"),
        )
        .where(
            F.col("customer_id").isNotNull()
            & (F.col("customer_id") != "")
            & F.col("invoice_id").isNotNull()
            & ~F.upper(F.col("invoice_id")).startswith("C")
            & (F.col("quantity") > 0)
            & (F.col("unit_price") > 0)
            & F.col("invoice_at").isNotNull()
        )
    )


def _ts(moment):
    return F.to_timestamp(F.lit(fmt(moment)), TS_FORMAT_SPARK)


def average_half_even(total_amount, order_count):
    """total/order_count с округлением half even до копеек (Spark: bround).

    decimal(20,6) / целое даёт в Spark decimal(38,24): 24 знака после запятой, так что
    ничья на третьем знаке не искажается промежуточным округлением; затем bround.
    """
    return F.bround(total_amount / order_count, 2).cast("decimal(20,2)")


def snapshot_examples(positives: DataFrame, window: dict) -> DataFrame:
    """Примеры одного снимка: допустимые клиенты по истории и метка по будущему."""
    invoice_at = F.col("invoice_at")
    history = positives.where(
        (invoice_at >= _ts(window["history_start"])) & (invoice_at < _ts(window["history_end"]))
    )
    features = history.groupBy("customer_id").agg(
        F.countDistinct("invoice_id").cast("long").alias("order_count"),
        F.sum(F.col("quantity").cast("decimal(20,0)") * F.col("unit_price"))
        .cast("decimal(20,6)")
        .alias("total_amount"),
    )
    future = (
        positives.where(
            (invoice_at >= _ts(window["future_start"])) & (invoice_at < _ts(window["future_end"]))
        )
        .select("customer_id")
        .distinct()
        .withColumn("has_future_purchase", F.lit(1))
    )
    joined = features.join(future, on="customer_id", how="left")
    return joined.select(
        F.col("customer_id").cast("string").alias("customer_id"),
        F.lit(window["as_of"]).alias("as_of"),
        F.col("order_count"),
        F.col("total_amount"),
        average_half_even(F.col("total_amount"), F.col("order_count")).alias("average_order_amount"),
        F.coalesce(F.col("has_future_purchase"), F.lit(0)).cast("long").alias("label"),
        F.lit(window["split"]).alias("split"),
    )
````

### `hw3/src/hw3/spark_build_examples.py`

````python
"""Spark-приложение online_retail_training: журнал → временные примеры (Parquet).

Запускается через spark-submit из стадии build_examples; весь расчёт — в Spark.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

APP_NAME = "online_retail_training"


def build_session(master: str | None):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(APP_NAME)
        .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "localhost"))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.sql.session.timeZone", "UTC")  # время источника без пояса: не сдвигаем
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("S3_ACCESS_KEY", "local-hw3"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("S3_SECRET_KEY", "local-hw3-only"))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.directory.marker.retention", "delete")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
    )
    if master:
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--request-path", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True, help="каталог examples/ (s3a:// или локальный)")
    parser.add_argument("--summary", required=True, help="локальный JSON с размерами частей")
    parser.add_argument("--master", default=None)
    args = parser.parse_args(argv)

    from pyspark.sql import functions as F

    from hw3.common import load_context
    from hw3.examples_spark import positive_purchases, read_history, snapshot_examples
    from hw3.windows import build_windows

    ctx = load_context(args.request_path, args.run_id)
    windows = build_windows(ctx.request)
    spark = build_session(args.master)
    summary = []
    try:
        positives = positive_purchases(read_history(spark, args.input)).cache()
        for window in windows:
            frame = snapshot_examples(positives, window).cache()
            stats = frame.agg(
                F.count(F.lit(1)).alias("n"), F.coalesce(F.sum("label"), F.lit(0)).alias("n_positive")
            ).first()
            # coalesce(1): примеры малы; повторный запуск заменяет каталог целиком (overwrite).
            frame.coalesce(1).write.mode("overwrite").parquet(f"{args.output.rstrip('/')}/{window['split']}")
            summary.append(
                {"split": window["split"], "as_of": window["as_of"],
                 "n": int(stats["n"]), "n_positive": int(stats["n_positive"])}
            )
            frame.unpersist()
    finally:
        spark.stop()
    with open(args.summary, "w", encoding="utf-8") as stream:
        json.dump(summary, stream, sort_keys=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
````

### `hw3/src/hw3/build_examples.py`

````python
"""Стадия build_examples: окна и разметка на Spark → examples/{train,validation,test} + manifest."""
from __future__ import annotations

import json
import os
import subprocess
import tempfile

from hw3.common import (
    BUCKET, CONTRACT_VERSION, RunContext, delete_prefix, s3_client,
)
from hw3.windows import build_windows, ensure_observed, fmt

SPARK_APP = "online_retail_training"
SCHEMA = [
    ("customer_id", "string"), ("as_of", "string"), ("order_count", "int64"),
    ("total_amount", "decimal(20,6)"), ("average_order_amount", "decimal(20,2)"),
    ("label", "int64"), ("split", "string"),
]


def spark_command(ctx: RunContext, summary_path: str) -> list[str]:
    return [
        "spark-submit",
        "--master", os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
        "--name", SPARK_APP,
        "--driver-memory", "1g",
        "--executor-memory", "1g",
        "--total-executor-cores", "2",
        "--conf", f"spark.driver.host={os.getenv('SPARK_DRIVER_HOST', 'airflow-scheduler')}",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark_build_examples.py"),
        "--request-path", ctx.request_path,
        "--run-id", ctx.execution_id,
        "--input", f"s3a://{BUCKET}/{ctx.prefix}input/input.csv.gz",
        "--output", f"s3a://{BUCKET}/{ctx.prefix}examples",
        "--summary", summary_path,
    ]


def run(ctx: RunContext) -> None:
    windows = build_windows(ctx.request)
    ensure_observed(ctx.request, windows)  # INCOMPLETE_OBSERVATION: до всякой работы и публикации

    client = s3_client()
    # Повтор стадии заменяет результат: прежние части (в том числе чужие хвосты) уходят.
    delete_prefix(client, ctx.prefix + "examples/")

    with tempfile.TemporaryDirectory() as tmp:
        summary_path = os.path.join(tmp, "summary.json")
        completed = subprocess.run(
            spark_command(ctx, summary_path), check=False,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        # Вывод Spark попадает в лог задачи Airflow (последние строки: полный лог велик).
        print("\n".join((completed.stdout or "").splitlines()[-80:]))
        if completed.returncode:
            raise RuntimeError(f"spark-submit завершился с кодом {completed.returncode}")
        with open(summary_path, encoding="utf-8") as stream:
            sizes = {item["split"]: item for item in json.load(stream)}

    # S3A может оставить нулевые «каталоги» (ключи, оканчивающиеся на `/`): это не результат.
    keys = [
        item["Key"]
        for page in client.get_paginator("list_objects_v2").paginate(
            Bucket=BUCKET, Prefix=ctx.prefix + "examples/"
        )
        for item in page.get("Contents", [])
    ]
    for key in keys:
        # ключи-«каталоги» и служебные маркеры Spark (_SUCCESS) результатом не являются
        if key.endswith("/") or key.endswith("/_SUCCESS"):
            client.delete_object(Bucket=BUCKET, Key=key)
    for window in windows:
        part = f"{ctx.prefix}examples/{window['split']}/"
        if not any(k.startswith(part) and k.endswith(".parquet") for k in keys):
            raise RuntimeError(f"нет Parquet-файла для части {window['split']}")

    manifest = {
        "contract_version": CONTRACT_VERSION,
        "execution_id": ctx.execution_id,
        "dataset_version": ctx.request["dataset_version"],
        "input_sha256": ctx.request["input_sha256"],
        "observed_from": ctx.request["observed_from"],
        "observed_until": ctx.request["observed_until"],
        "history_days": ctx.request["history_days"],
        "horizon_days": ctx.request["horizon_days"],
        "schema": [{"name": n, "type": t} for n, t in SCHEMA],
        "snapshots": [
            {
                "split": w["split"], "as_of": w["as_of"],
                "history_start": fmt(w["history_start"]), "history_end": fmt(w["history_end"]),
                "future_start": fmt(w["future_start"]), "future_end": fmt(w["future_end"]),
                "n": sizes[w["split"]]["n"], "n_positive": sizes[w["split"]]["n_positive"],
            }
            for w in windows
        ],
    }
    client.put_object(
        Bucket=BUCKET, Key=ctx.prefix + "examples/manifest.json",
        Body=json.dumps(manifest, sort_keys=True, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )
    print({k: v["n"] for k, v in sizes.items()}, "примеров по частям")
````

### `hw3/src/hw3/modeling.py`

````python
"""Модели HW3: конфигурации кандидатов, Pipeline, метрики, правило выбора, комплект.

Чистая логика без S3 и MLflow: проверяется независимо от среды.
"""
from __future__ import annotations

import hashlib
import importlib
import importlib.metadata
import json
import math
import re
from pathlib import Path

import numpy as np

SEED = 2026
CLIP = 1e-12
TIE = 1e-12
FEATURES = (
    ("order_count", "int64"),
    ("total_amount", "decimal(20,6)"),
    ("average_order_amount", "decimal(20,2)"),
)
FAMILY_RANK = {"constant": 0, "logistic": 1, "tree": 2}
SELECTION_RULE = "validation_log_loss_v1"
SCHEMA_VERSION = "hw3-features-v1"
ALLOWED_PREPROCESSING = {
    "sklearn.preprocessing.StandardScaler",
    "sklearn.preprocessing.MinMaxScaler",
    "sklearn.preprocessing.MaxAbsScaler",
    "sklearn.preprocessing.RobustScaler",
    "sklearn.preprocessing.FunctionTransformer",
}
TREE_DEPTHS = {2, 3, 4, 5}
TREE_LEAVES = {20, 50, 100}
_ID = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_STEP_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,31}")


def dumps(value) -> str:
    """JSON артефактов: UTF-8, ключи без повторов, только конечные числа."""
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2) + "\n"


# --- конфигурации --------------------------------------------------------------------

def _fail(message: str):
    raise ValueError("config/candidates.json: " + message)


def load_candidates(path: str | Path) -> list[dict]:
    """Читает и проверяет объявленные конфигурации (раздел 4 контракта и ограничения HW3.md)."""
    try:
        candidates = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        _fail(f"не читается: {error}")
    if not isinstance(candidates, list) or not candidates:
        _fail("ожидается непустой JSON-массив")
    seen = set()
    for item in candidates:
        if not isinstance(item, dict) or set(item) != {
            "experiment_id", "family", "preprocessing", "estimator_params",
        }:
            _fail("у кандидата ровно поля experiment_id, family, preprocessing, estimator_params")
        eid, family = item["experiment_id"], item["family"]
        if not isinstance(eid, str) or not _ID.fullmatch(eid):
            _fail(f"experiment_id {eid!r}: ASCII [A-Za-z0-9_.-], до 64 символов")
        if eid in seen:
            _fail(f"experiment_id {eid!r} повторяется")
        seen.add(eid)
        if family not in FAMILY_RANK:
            _fail(f"{eid}: family должно быть constant, logistic или tree")
        _check_preprocessing(eid, item["preprocessing"])
        _check_estimator(eid, family, item["estimator_params"], item["preprocessing"])
    families = [item["family"] for item in candidates]
    if families.count("constant") != 1 or "logistic" not in families or "tree" not in families:
        _fail("нужны ровно одна константа и минимум по одному logistic и tree")
    constant = next(item for item in candidates if item["family"] == "constant")
    if constant["experiment_id"] != "constant":
        _fail('у константы experiment_id должен быть "constant"')
    return candidates


def _check_preprocessing(eid: str, steps) -> None:
    if not isinstance(steps, list):
        _fail(f"{eid}: preprocessing — список")
    names = set()
    for step in steps:
        if not isinstance(step, dict) or set(step) != {"name", "class", "params"}:
            _fail(f"{eid}: шаг preprocessing — поля name, class, params")
        if not isinstance(step["name"], str) or not _STEP_NAME.fullmatch(step["name"]) or step["name"] == "model":
            _fail(f"{eid}: недопустимое имя шага {step['name']!r}")
        if step["name"] in names:
            _fail(f"{eid}: имя шага {step['name']!r} повторяется")
        names.add(step["name"])
        if step["class"] not in ALLOWED_PREPROCESSING:
            _fail(f"{eid}: класс {step['class']!r} не разрешён")
        if not isinstance(step["params"], dict):
            _fail(f"{eid}: params шага — объект")
        if step["class"].endswith("FunctionTransformer"):
            if set(step["params"]) - {"func"} or step["params"].get("func") not in (None, "numpy.log1p"):
                _fail(f"{eid}: FunctionTransformer допускает только func = null или \"numpy.log1p\"")


def _check_estimator(eid: str, family: str, params, preprocessing) -> None:
    if not isinstance(params, dict):
        _fail(f"{eid}: estimator_params — объект")
    if family == "constant":
        if params or preprocessing:
            _fail("constant: preprocessing=[] и estimator_params={}")
        return
    if params.get("random_state", SEED) != SEED:
        _fail(f"{eid}: random_state должен быть {SEED} или отсутствовать")
    if params.get("class_weight") is not None:
        _fail(f"{eid}: class_weight должен быть None (веса классов не меняются)")
    if family == "tree":
        if params.get("max_depth") not in TREE_DEPTHS:
            _fail(f"{eid}: max_depth — одно из {sorted(TREE_DEPTHS)}")
        if params.get("min_samples_leaf") not in TREE_LEAVES or isinstance(params.get("min_samples_leaf"), bool):
            _fail(f"{eid}: min_samples_leaf — одно из {sorted(TREE_LEAVES)}")
        if params.get("criterion", "gini") != "gini" or params.get("splitter", "best") != "best":
            _fail(f"{eid}: criterion=gini и splitter=best зафиксированы")


# --- Pipeline ------------------------------------------------------------------------

def build_pipeline(candidate: dict):
    """Собирает необученный Pipeline из конфигурации: без чтения данных, сети и обучения."""
    from sklearn.dummy import DummyClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.tree import DecisionTreeClassifier

    steps = []
    for step in candidate["preprocessing"]:
        module, _, name = step["class"].rpartition(".")
        params = dict(step["params"])
        if name == "FunctionTransformer":
            params["func"] = np.log1p if params.get("func") == "numpy.log1p" else None
        steps.append((step["name"], getattr(importlib.import_module(module), name)(**params)))
    family, params = candidate["family"], dict(candidate["estimator_params"])
    if family == "constant":
        # random_state есть у DummyClassifier, значит, по контракту он равен 2026 и виден в resolved_params.
        estimator = DummyClassifier(strategy="prior", random_state=SEED)
    elif family == "logistic":
        estimator = LogisticRegression(**{**params, "random_state": SEED})
    else:
        estimator = DecisionTreeClassifier(**{**params, "random_state": SEED})
    steps.append(("model", estimator))
    pipeline = Pipeline(steps)
    # Для всех компонентов, поддерживающих random_state, он фактически равен 2026 (раздел 4 контракта).
    for _, step in pipeline.steps:
        if "random_state" in step.get_params(deep=False):
            step.set_params(random_state=SEED)
    return pipeline


def _jsonable(value):
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, np.generic):
        return _jsonable(value.item())
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("нефинитный параметр модели")
        return value
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if value is np.log1p:
        return "numpy.log1p"
    raise ValueError(f"параметр {value!r} не сериализуется")


def resolved_params(pipeline) -> dict:
    """Фактические параметры всех шагов Pipeline, включая значения по умолчанию библиотеки."""
    return {
        "pipeline": [
            {
                "name": name,
                "class": type(step).__module__ + "." + type(step).__name__,
                "params": _jsonable(step.get_params(deep=False)),
            }
            for name, step in pipeline.steps
        ]
    }


# --- метрики -------------------------------------------------------------------------

def binary_log_loss(y, p) -> float:
    """Средний бинарный log loss, натуральный логарифм, clipping [1e-12, 1-1e-12]."""
    y = np.asarray(y, dtype="float64")
    clipped = np.clip(np.asarray(p, dtype="float64"), CLIP, 1.0 - CLIP)
    return float(-np.mean(y * np.log(clipped) + (1.0 - y) * np.log(1.0 - clipped)))


def group_metrics(y, p) -> dict:
    """n, n_positive, log_loss, roc_auc и причины отсутствия (раздел 6 контракта)."""
    from sklearn.metrics import roc_auc_score

    y = np.asarray(y)
    n, positives = int(len(y)), int(np.sum(y))
    if n == 0:
        return dict(n=0, n_positive=0, log_loss=None, roc_auc=None,
                    log_loss_reason="empty_group", roc_auc_reason="empty_group")
    result = dict(n=n, n_positive=positives, log_loss=binary_log_loss(y, p), log_loss_reason=None)
    if positives in (0, n):
        return {**result, "roc_auc": None, "roc_auc_reason": "single_class"}
    # Равные значения вносят половинный вклад (sklearn считает ROC по порогам).
    return {**result, "roc_auc": float(roc_auc_score(y, p)), "roc_auc_reason": None}


def select_experiment(results: list[dict]) -> dict:
    """Минимальный validation log loss; в пределах 1e-12 — константа, логистика, дерево,
    внутри семейства меньший experiment_id."""
    best = min(item["validation_log_loss"] for item in results)
    tied = [item for item in results if item["validation_log_loss"] - best <= TIE]
    return min(tied, key=lambda item: (FAMILY_RANK[item["family"]], item["experiment_id"]))


# --- комплект ------------------------------------------------------------------------

def freeze_requirements() -> str:
    """Точный список установленных пакетов: окружение, в котором обучена модель."""
    seen = {}
    for dist in importlib.metadata.distributions():
        name = dist.metadata["Name"]
        if name:
            seen[re.sub(r"[-_.]+", "-", name).lower()] = f"{name}=={dist.version}"
    return "\n".join(seen[key] for key in sorted(seen)) + "\n"


def schema_document() -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "features": [{"name": n, "source_type": t, "model_type": "float64"} for n, t in FEATURES],
        "positive_class": 1,
    }


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def model_id_of(files: list[dict]) -> str:
    """SHA-256 канонического JSON списка файлов (раздел 7 контракта)."""
    body = json.dumps(sorted(files, key=lambda f: f["path"]), sort_keys=True,
                      separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def write_bundle(pipeline, family: str, directory: Path, lock_text: str | None = None) -> dict:
    """pipeline.joblib, schema.json, requirements.lock и manifest.json; возвращает манифест."""
    import joblib

    directory.mkdir(parents=True, exist_ok=True)
    joblib.dump(pipeline, directory / "pipeline.joblib")
    (directory / "schema.json").write_text(dumps(schema_document()), encoding="utf-8")
    (directory / "requirements.lock").write_text(
        lock_text if lock_text is not None else freeze_requirements(), encoding="utf-8")
    files = [{"path": name, "sha256": _sha256(directory / name)}
             for name in ("pipeline.joblib", "requirements.lock", "schema.json")]
    manifest = {"contract_version": "hw3-temporal-v1", "model_id": model_id_of(files),
                "family": family, "files": files}
    (directory / "manifest.json").write_text(dumps(manifest), encoding="utf-8")
    return manifest


LOCKED_PACKAGES = ("scikit-learn", "numpy", "pandas", "scipy", "pyarrow", "joblib", "mlflow", "boto3")


def checked_lock(text: str) -> str:
    """requirements.lock из Git должен описывать именно то окружение, в котором идёт обучение."""
    def norm(name: str) -> str:
        return re.sub(r"[-_.]+", "-", name).lower()

    def pins(body: str) -> dict:
        return {norm(line.split("==")[0]): line.split("==")[1].strip()
                for line in body.splitlines() if "==" in line and not line.startswith("#")}

    locked, actual = pins(text), pins(freeze_requirements())
    for name in LOCKED_PACKAGES:
        if locked.get(name) != actual.get(name):
            raise RuntimeError(
                f"hw3/requirements.lock не соответствует окружению: {name} "
                f"в lock {locked.get(name)}, установлен {actual.get(name)}"
            )
    return text
````

### `hw3/src/hw3/frames.py`

````python
"""Таблицы примеров → признаки float64, метки, срез, ключи; таблица прогнозов."""
from __future__ import annotations

import io

import numpy as np

from hw3.modeling import FEATURES


def examples_to_frames(table):
    """Сортировка по (as_of, customer_id); decimal → float64 ровно один раз.

    Возвращает ключи, признаки (DataFrame из трёх float64-колонок в порядке схемы),
    метки (int64) и признак среза order_count == 1. Пустая таблица допустима.
    """
    import pandas as pd

    frame = table.to_pandas().sort_values(["as_of", "customer_id"], kind="stable").reset_index(drop=True)
    features = pd.DataFrame(
        {name: pd.Series([float(v) for v in frame[name]], dtype="float64") for name, _ in FEATURES}
    )
    keys = frame[["customer_id", "as_of", "split"]]
    return keys, features, frame["label"].astype("int64").to_numpy(), (frame["order_count"].to_numpy() == 1)


def predictions_table(experiment_id: str, keys, y, p, in_slice):
    import pyarrow as pa

    schema = pa.schema([
        ("experiment_id", pa.string()), ("customer_id", pa.string()), ("as_of", pa.string()),
        ("split", pa.string()), ("label", pa.int64()), ("probability", pa.float64()), ("in_slice", pa.bool_()),
    ])
    return pa.table({
        "experiment_id": [experiment_id] * len(y), "customer_id": keys["customer_id"].tolist(),
        "as_of": keys["as_of"].tolist(), "split": keys["split"].tolist(), "label": [int(v) for v in y],
        "probability": [float(v) for v in p], "in_slice": [bool(v) for v in in_slice],
    }, schema=schema)


def parquet_bytes(table) -> bytes:
    import pyarrow.parquet as pq

    sink = io.BytesIO()
    pq.write_table(table, sink)
    return sink.getvalue()
````

### `hw3/src/hw3/tracking.py`

````python
"""MLflow: один parent run на исполнение, child run на кандидата.

Повтор стадии возобновляет те же run ID (поиск по тегам) и заменяет артефакты.
"""
from __future__ import annotations

import os
import time

from hw3.common import CONTRACT_VERSION, RunContext

EXPERIMENT = "hw3"


class Tracker:
    def __init__(self, ctx: RunContext):
        from mlflow import MlflowClient

        self.client = MlflowClient(tracking_uri=os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
        self.ctx = ctx
        existing = self.client.get_experiment_by_name(EXPERIMENT)
        self.experiment_id = existing.experiment_id if existing else self.client.create_experiment(EXPERIMENT)

    def base_tags(self) -> dict:
        request = self.ctx.request
        return {
            "contract_version": CONTRACT_VERSION,
            "execution_id": request["execution_id"],
            "submission_sha": request["submission_sha"],
            "dataset_version": request["dataset_version"],
            "input_sha256": request["input_sha256"],
            "seed": "2026",
        }

    def _find_or_create(self, filter_string: str, tags: dict, name: str) -> str:
        runs = self.client.search_runs([self.experiment_id], filter_string, max_results=10)
        if len(runs) > 1:
            raise RuntimeError(f"в MLflow несколько run по условию: {filter_string}")
        if runs:
            run_id = runs[0].info.run_id
            # Логировать можно только в активный run: возобновляем.
            self.client.update_run(run_id, status="RUNNING")
            self.client.log_batch(run_id, tags=self._tags(tags))
            return run_id
        run = self.client.create_run(self.experiment_id, tags={**tags, "mlflow.runName": name})
        return run.info.run_id

    @staticmethod
    def _tags(tags: dict):
        from mlflow.entities import RunTag

        return [RunTag(k, str(v)) for k, v in tags.items()]

    def parent(self) -> str:
        tags = {**self.base_tags(), "role": "parent"}
        condition = " and ".join(
            f"tags.{k} = '{tags[k]}'" for k in ("contract_version", "execution_id", "submission_sha", "role")
        )
        return self._find_or_create(condition, tags, f"hw3-{self.ctx.execution_id}")

    def child(self, parent_id: str, experiment_id: str, family: str) -> str:
        tags = {**self.base_tags(), "role": "child", "parent_run_id": parent_id,
                "mlflow.parentRunId": parent_id, "experiment_id": experiment_id, "family": family}
        condition = (f"tags.role = 'child' and tags.parent_run_id = '{parent_id}' "
                     f"and tags.experiment_id = '{experiment_id}'")
        return self._find_or_create(condition, tags, experiment_id)

    def log(self, run_id: str, params: dict | None = None, metrics: dict | None = None) -> None:
        from mlflow.entities import Metric, Param

        now = int(time.time() * 1000)
        metric_list = [Metric(k, float(v), now, 0) for k, v in (metrics or {}).items()]
        param_list = [Param(str(k), str(v)) for k, v in (params or {}).items()]
        # MLflow принимает не более 100 параметров за один log_batch: отправляем порциями.
        chunks = [param_list[i:i + 80] for i in range(0, len(param_list), 80)] or [[]]
        for index, chunk in enumerate(chunks):
            self.client.log_batch(run_id, metrics=metric_list if index == 0 else [], params=chunk)

    def artifact(self, run_id: str, path, artifact_path: str | None = None) -> None:
        self.client.log_artifact(run_id, str(path), artifact_path)

    def artifacts(self, run_id: str, directory, artifact_path: str) -> None:
        self.client.log_artifacts(run_id, str(directory), artifact_path)

    def finish(self, run_id: str) -> None:
        self.client.set_terminated(run_id, "FINISHED")
````

### `hw3/src/hw3/train_select.py`

````python
"""Стадия train_select: обучение кандидатов на train, выбор по validation, комплект модели.

Читает только examples/train, examples/validation и config/candidates.json.
Test, сырой журнал и старые результаты не используются.
"""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

import numpy as np

from hw3.common import (
    BUCKET, SPLITS, RunContext, StageError, delete_prefix, put_bytes, read_parquet_prefix, s3_client,
)
from hw3.frames import examples_to_frames, parquet_bytes, predictions_table
from hw3.modeling import (
    SEED, SELECTION_RULE, build_pipeline, checked_lock, dumps, group_metrics, load_candidates,
    resolved_params, select_experiment, write_bundle,
)
from hw3.windows import build_windows, fmt

CANDIDATES_PATH = os.getenv("HW3_CANDIDATES", "/opt/hw3/config/candidates.json")
LOCK_PATH = os.getenv("HW3_REQUIREMENTS_LOCK", "/opt/hw3/requirements.lock")


def _load_split(client, ctx: RunContext, split: str, empty_code: str):
    """Примеры части; пустая или отсутствующая часть — понятный отказ."""
    table = read_parquet_prefix(client, f"{ctx.prefix}examples/{split}/")
    if table is None or table.num_rows == 0:
        raise StageError(empty_code, f"часть {split} пуста или отсутствует")
    return examples_to_frames(table)


def run(ctx: RunContext) -> None:
    from threadpoolctl import threadpool_limits

    from hw3.tracking import Tracker

    candidates = load_candidates(CANDIDATES_PATH)
    client = s3_client()
    train_keys, x_train, y_train, _ = _load_split(client, ctx, "train", "EMPTY_TRAIN")
    if len(set(y_train.tolist())) < 2:
        raise StageError("TRAIN_SINGLE_CLASS", "в train только один класс: обучать нечего")
    val_keys, x_val, y_val, val_slice = _load_split(client, ctx, "validation", "EMPTY_VALIDATION")
    p_train = float(np.sum(y_train)) / len(y_train)

    # 1. Обучение и оценка на validation (в памяти, до выбора).
    results = []
    np.random.seed(SEED)
    for candidate in candidates:
        pipeline = build_pipeline(candidate)
        with threadpool_limits(limits=1):
            pipeline.fit(x_train, y_train)
            classes = list(pipeline.classes_)
            if classes != [0, 1]:
                raise RuntimeError(f"{candidate['experiment_id']}: классы модели {classes}")
            probability = pipeline.predict_proba(x_val)[:, 1]
        metrics = group_metrics(y_val, probability)
        results.append({
            "experiment_id": candidate["experiment_id"], "family": candidate["family"], "config": candidate,
            "pipeline": pipeline, "resolved_params": resolved_params(pipeline), "probability": probability,
            "metrics": metrics, "validation_log_loss": metrics["log_loss"],
        })

    # 2. Правило выбора: только validation.
    chosen = select_experiment(results)

    # 3. Комплект выбранной модели.
    work = Path(tempfile.mkdtemp(prefix="hw3-train-select-"))
    bundle_dir = work / "bundle"
    if not Path(LOCK_PATH).is_file():
        raise RuntimeError("нет hw3/requirements.lock: сгенерируйте его (команда в README) и закоммитьте")
    lock_text = checked_lock(Path(LOCK_PATH).read_text(encoding="utf-8"))
    manifest = write_bundle(chosen["pipeline"], chosen["family"], bundle_dir, lock_text)

    # 4. MLflow: parent на исполнение, child на кандидата (повтор возобновляет те же run ID).
    tracker = Tracker(ctx)
    parent_id = tracker.parent()
    windows = {w["split"]: w for w in build_windows(ctx.request)}
    run_params = {
        # версия данных и кода, календарь и окна: общие для parent и каждого child
        "contract_version": ctx.request["contract_version"], "execution_id": ctx.execution_id,
        "dataset_version": ctx.request["dataset_version"],
        "input_sha256": ctx.request["input_sha256"], "submission_sha": ctx.request["submission_sha"],
        "history_days": ctx.request["history_days"], "horizon_days": ctx.request["horizon_days"],
        "observed_from": ctx.request["observed_from"], "observed_until": ctx.request["observed_until"],
        "seed": SEED, "n_train": len(y_train), "n_validation": len(y_val),
    }
    for split, w in windows.items():
        run_params[f"snapshot.{split}.as_of"] = w["as_of"]
        run_params[f"{split}_as_of"] = w["as_of"]
        for part in ("history_start", "history_end", "future_start", "future_end"):
            run_params[f"window.{split}.{part}"] = fmt(w[part])
    run_params["snapshots"] = json.dumps(
        [{"as_of": w["as_of"], "split": split} for split, w in windows.items()], sort_keys=True, separators=(",", ":"))
    run_params["windows"] = json.dumps(
        {split: {part: (w[part] if part == "as_of" else fmt(w[part]))
                 for part in ("as_of", "history_start", "history_end", "future_start", "future_end")}
         for split, w in windows.items()}, sort_keys=True, separators=(",", ":"))
    tracker.log(parent_id, params={**run_params, "selection_rule": SELECTION_RULE})

    common = {"contract_version": "hw3-temporal-v1", "execution_id": ctx.execution_id}
    # Каноническая таблица validation-метрик (S3 и parent); в каждый child идёт запись его кандидата.
    validation_records = [
        {"experiment_id": r["experiment_id"], "role": "candidate", "split": "validation", "group": "all", **r["metrics"]}
        for r in results
    ]
    metrics_doc = {**common, "records": validation_records}
    experiments, prediction_tables = [], []
    for item in results:
        child_id = tracker.child(parent_id, item["experiment_id"], item["family"])
        table = predictions_table(item["experiment_id"], val_keys, y_val, item["probability"], val_slice)
        prediction_tables.append(table)
        experiments.append({
            "experiment_id": item["experiment_id"], "family": item["family"], "config": item["config"],
            "resolved_params": item["resolved_params"], "mlflow_run_id": child_id, "status": "FINISHED",
        })
        tracker.log(
            child_id,
            params={**run_params, "experiment_id": item["experiment_id"], "family": item["family"],
                    "config": json.dumps(item["config"], sort_keys=True, separators=(",", ":")),
                    "resolved_params": json.dumps(item["resolved_params"], sort_keys=True, separators=(",", ":")),
                    "preprocessing": json.dumps(item["config"]["preprocessing"], sort_keys=True, separators=(",", ":")),
                    "estimator_params": json.dumps(item["config"]["estimator_params"], sort_keys=True, separators=(",", ":")),
                    **{str(k): json.dumps(v) if isinstance(v, (dict, list)) else v
                       for k, v in item["config"]["estimator_params"].items()},
                    # все параметры каждого шага Pipeline (включая значения по умолчанию): шаг__параметр
                    **{f"{step['name']}__{k}": json.dumps(v) if isinstance(v, (dict, list)) else v
                       for step in item["resolved_params"]["pipeline"] for k, v in step["params"].items()}},
            # Скаляры: только определённые log_loss и roc_auc; шаблон {split}.{role}.{group}.{metric}
            # (как у test.selected.all.log_loss) и короткое имя validation.{metric}.
            metrics={name: v for k, v in item["metrics"].items() if k in {"log_loss", "roc_auc"} and v is not None
                     for name in (f"validation.candidate.all.{k}", f"validation.{k}")},
        )
        folder = work / "child" / item["experiment_id"]
        folder.mkdir(parents=True)
        (folder / "config.json").write_text(dumps(item["config"]), encoding="utf-8")
        (folder / "validation_predictions.parquet").write_bytes(parquet_bytes(table))
        # В child — validation-метрики только своего кандидата (та же форма, что у канонического файла).
        own = [r for r in validation_records if r["experiment_id"] == item["experiment_id"]]
        (folder / "validation_metrics.json").write_text(dumps({**common, "records": own}), encoding="utf-8")
        for name in ("config.json", "validation_predictions.parquet", "validation_metrics.json"):
            tracker.artifact(child_id, folder / name)
        if item["experiment_id"] == chosen["experiment_id"]:
            tracker.artifacts(child_id, bundle_dir, "bundle")
        tracker.finish(child_id)

    # 5. Артефакты стадии: S3 и parent run.
    import pyarrow as pa

    experiments_doc = {**common, "submission_sha": ctx.request["submission_sha"],
                       "dataset_version": ctx.request["dataset_version"],
                       "input_sha256": ctx.request["input_sha256"], "candidates": experiments}
    chosen_run = next(e["mlflow_run_id"] for e in experiments if e["experiment_id"] == chosen["experiment_id"])
    selected_doc = {
        **common, "submission_sha": ctx.request["submission_sha"], "dataset_version": ctx.request["dataset_version"],
        "input_sha256": ctx.request["input_sha256"], "experiment_id": chosen["experiment_id"],
        "family": chosen["family"], "mlflow_run_id": chosen_run,
        "validation_log_loss": chosen["validation_log_loss"], "p_train": p_train,
        "model_id": manifest["model_id"], "selection_rule": SELECTION_RULE,
    }
    predictions_bytes = parquet_bytes(pa.concat_tables(prediction_tables))

    prefix = ctx.prefix + "selection/"
    delete_prefix(client, prefix)  # повтор стадии заменяет результат целиком
    put_bytes(client, prefix + "experiments.json", dumps(experiments_doc).encode(), "application/json")
    put_bytes(client, prefix + "validation_predictions.parquet", predictions_bytes)
    put_bytes(client, prefix + "validation_metrics.json", dumps(metrics_doc).encode(), "application/json")
    put_bytes(client, prefix + "selected.json", dumps(selected_doc).encode(), "application/json")
    for path in sorted(bundle_dir.iterdir()):
        put_bytes(client, f"{prefix}bundle/{path.name}", path.read_bytes())

    parent_files = work / "parent"
    parent_files.mkdir()
    (parent_files / "request.json").write_bytes(ctx.request_bytes)
    (parent_files / "experiments.json").write_text(dumps(experiments_doc), encoding="utf-8")
    (parent_files / "selected.json").write_text(dumps(selected_doc), encoding="utf-8")
    (parent_files / "validation_metrics.json").write_text(dumps(metrics_doc), encoding="utf-8")
    for path in sorted(parent_files.iterdir()):
        tracker.artifact(parent_id, path)

    rows = ", ".join(f"{r['experiment_id']}={r['validation_log_loss']:.6f}" for r in results)
    print(f"validation log loss: {rows}")
    print(f"выбран {chosen['experiment_id']} ({chosen['family']}), model_id {manifest['model_id'][:12]}…, p_train={p_train:.4f}")
````

### `hw3/src/hw3/apply_bundle.py`

````python
"""Применение комплекта в ОТДЕЛЬНОМ процессе.

Самодостаточный скрипт: только joblib, pandas и pyarrow. Без пакета hw3, S3, MLflow и CSV:
комплект должен работать как артефакт, а не как приложение к коду решения.
"""
import argparse
import json


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bundle", required=True)
    parser.add_argument("--features", required=True, help="Parquet с тремя float64-признаками")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    import joblib
    import pandas as pd

    with open(f"{args.bundle}/schema.json", encoding="utf-8") as stream:
        schema = json.load(stream)
    names = [feature["name"] for feature in schema["features"]]  # порядок признаков задаёт схема
    frame = pd.read_parquet(args.features)[names].astype("float64")
    if frame.empty:
        probabilities = []
    else:
        model = joblib.load(f"{args.bundle}/pipeline.joblib")
        column = list(model.classes_).index(schema["positive_class"])
        probabilities = [float(v) for v in model.predict_proba(frame)[:, column]]
    with open(args.output, "w", encoding="utf-8") as stream:
        json.dump({"probabilities": probabilities}, stream, allow_nan=False)


if __name__ == "__main__":
    main()
````

### `hw3/src/hw3/evaluate.py`

````python
"""Стадия evaluate: применение зафиксированного комплекта к test и итоговые метрики.

Не обучает моделей и не меняет selection/. Комплект загружается в отдельном процессе.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import numpy as np

from hw3.common import (
    BUCKET, RunContext, StageError, delete_prefix, put_bytes, read_parquet_prefix, s3_client,
)
from hw3.frames import examples_to_frames, parquet_bytes, predictions_table
from hw3.modeling import dumps, group_metrics, model_id_of

APPLY_SCRIPT = Path(__file__).with_name("apply_bundle.py")
BUNDLE_FILES = ("manifest.json", "pipeline.joblib", "requirements.lock", "schema.json")
GROUPS = (("all", None), ("order_count_eq_1", "slice"))
TOLERANCE = 1e-9


def _get(client, key: str) -> bytes:
    return client.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def _download_bundle(client, prefix: str, directory: Path, selected: dict) -> None:
    """Файлы комплекта из selection/bundle/ и проверка их целостности (INVALID_BUNDLE)."""
    import hashlib

    directory.mkdir(parents=True, exist_ok=True)
    for name in BUNDLE_FILES:
        try:
            (directory / name).write_bytes(_get(client, f"{prefix}selection/bundle/{name}"))
        except client.exceptions.NoSuchKey:
            raise StageError("INVALID_BUNDLE", f"в комплекте нет файла {name}") from None
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    files = manifest.get("files", [])
    if sorted(f.get("path") for f in files) != ["pipeline.joblib", "requirements.lock", "schema.json"]:
        raise StageError("INVALID_BUNDLE", "manifest.json: ожидаются ровно pipeline.joblib, requirements.lock, schema.json")
    for entry in files:
        if hashlib.sha256((directory / entry["path"]).read_bytes()).hexdigest() != entry["sha256"]:
            raise StageError("INVALID_BUNDLE", f"хеш {entry['path']} не совпадает с манифестом")
    if not (model_id_of(files) == manifest.get("model_id") == selected["model_id"]):
        raise StageError("INVALID_BUNDLE", "model_id комплекта не совпадает с selected.json")


def apply_in_subprocess(bundle_dir: Path, features, work: Path, tag: str) -> np.ndarray:
    """Вероятности класса 1 от загруженного комплекта; процесс не видит S3 и MLflow."""
    source, target = work / f"{tag}-features.parquet", work / f"{tag}-probabilities.json"
    features.to_parquet(source)
    environment = {
        "PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", "/"),
        "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1", "MKL_NUM_THREADS": "1",
    }
    done = subprocess.run(
        [sys.executable, str(APPLY_SCRIPT), "--bundle", str(bundle_dir), "--features", str(source),
         "--output", str(target)],
        env=environment, capture_output=True, text=True, check=False,
    )
    if done.returncode:
        raise StageError("INVALID_BUNDLE", "комплект не загрузился: " + (done.stderr or "")[-300:].strip())
    probabilities = np.array(json.loads(target.read_text(encoding="utf-8"))["probabilities"], dtype="float64")
    if len(probabilities) != len(features) or not np.isfinite(probabilities).all() \
            or (probabilities < 0).any() or (probabilities > 1).any():
        raise StageError("INVALID_BUNDLE", "комплект вернул недопустимые вероятности")
    return probabilities


def test_records(selected_id: str, y, p_selected, p_baseline, in_slice) -> list[dict]:
    """Четыре записи: выбранный вариант и константа, каждая в целом и на срезе."""
    records = []
    for role, experiment_id, probability in (
        ("selected", selected_id, p_selected), ("baseline", "constant", p_baseline),
    ):
        for group, kind in GROUPS:
            mask = np.ones(len(y), dtype=bool) if kind is None else np.asarray(in_slice, dtype=bool)
            records.append({
                "experiment_id": experiment_id, "role": role, "split": "test", "group": group,
                **group_metrics(y[mask], probability[mask]),
            })
    return records


def run(ctx: RunContext) -> None:
    from hw3.tracking import Tracker

    client = s3_client()
    prefix = ctx.prefix
    selected = json.loads(_get(client, prefix + "selection/selected.json"))
    work = Path(tempfile.mkdtemp(prefix="hw3-evaluate-"))
    bundle_dir = work / "bundle"
    _download_bundle(client, prefix, bundle_dir, selected)

    # Применение комплекта к validation: тот же комплект даёт те же вероятности, что при выборе.
    val_table = read_parquet_prefix(client, prefix + "examples/validation/")
    stored = read_parquet_prefix(client, prefix + "selection/validation_predictions.parquet")
    if val_table is not None and stored is not None and val_table.num_rows:
        val_keys, val_x, _, _ = examples_to_frames(val_table)
        mine = {(r["customer_id"], r["as_of"]): r["probability"] for r in stored.to_pylist()
                if r["experiment_id"] == selected["experiment_id"]}
        replay = apply_in_subprocess(bundle_dir, val_x, work, "validation")
        gap = max(abs(float(p) - mine[(c, a)]) for p, c, a in
                  zip(replay, val_keys["customer_id"], val_keys["as_of"]))
        if gap > TOLERANCE:
            raise StageError("INVALID_BUNDLE", f"комплект не воспроизводит validation-вероятности (до {gap:.1e})")

    # Test: пустой или отсутствующий допустим — тогда метрики неопределены (n = 0).
    from pyarrow import Table

    test_table = read_parquet_prefix(client, prefix + "examples/test/")
    if test_table is None:
        test_table = Table.from_pylist([], schema=val_table.schema) if val_table is not None else None
    keys, x_test, y_test, in_slice = examples_to_frames(test_table)
    p_selected = apply_in_subprocess(bundle_dir, x_test, work, "test")
    p_baseline = np.full(len(y_test), float(selected["p_train"]), dtype="float64")

    records = test_records(selected["experiment_id"], y_test, p_selected, p_baseline, in_slice)
    tables = [predictions_table(selected["experiment_id"], keys, y_test, p_selected, in_slice)]
    if selected["experiment_id"] != "constant":
        tables.append(predictions_table("constant", keys, y_test, p_baseline, in_slice))
    import pyarrow as pa

    metrics_doc = {"contract_version": "hw3-temporal-v1", "execution_id": ctx.execution_id, "records": records}
    predictions_bytes = parquet_bytes(pa.concat_tables(tables))

    out = prefix + "evaluation/"
    delete_prefix(client, out)  # повтор стадии заменяет результат целиком
    put_bytes(client, out + "test_predictions.parquet", predictions_bytes)
    put_bytes(client, out + "test_metrics.json", dumps(metrics_doc).encode(), "application/json")

    # MLflow: test-метрики и артефакты в parent run.
    tracker = Tracker(ctx)
    parent_id = tracker.parent()
    scalars = {}
    for record in records:
        for name in ("log_loss", "roc_auc"):  # неопределённая метрика (None) скаляром не отправляется
            if record[name] is not None:
                scalars[f"test.{record['role']}.{record['group']}.{name}"] = record[name]
    tracker.log(parent_id, metrics=scalars)
    (work / "test_metrics.json").write_text(dumps(metrics_doc), encoding="utf-8")
    (work / "test_predictions.parquet").write_bytes(predictions_bytes)
    tracker.artifact(parent_id, work / "test_metrics.json")
    tracker.artifact(parent_id, work / "test_predictions.parquet")

    for r in records:
        ll = "—" if r["log_loss"] is None else f"{r['log_loss']:.4f}"
        auc = "—" if r["roc_auc"] is None else f"{r['roc_auc']:.4f}"
        print(f"test {r['role']:8s} {r['group']:17s} n={r['n']} n_pos={r['n_positive']} log_loss={ll} roc_auc={auc}")
````

### `hw3/src/hw3/publish.py`

````python
"""Стадия publish: проверка согласованности, result.json и указатель current.json.

Не переобучает модель. Порядок записи: все файлы и result.json, и только затем одним
объектом current.json; при любом сбое новый ready-результат не появляется.
"""
from __future__ import annotations

import hashlib
import json

import numpy as np

from hw3.common import BUCKET, RunContext, put_bytes, read_parquet_prefix, s3_client
from hw3.modeling import dumps, group_metrics, model_id_of

TOLERANCE = 1e-9
REQUIRED = (
    "input/input.csv.gz", "input/request.json", "examples/manifest.json",
    "selection/experiments.json", "selection/validation_predictions.parquet",
    "selection/validation_metrics.json", "selection/selected.json",
    "selection/bundle/manifest.json", "selection/bundle/schema.json",
    "selection/bundle/requirements.lock", "selection/bundle/pipeline.joblib",
    "evaluation/test_predictions.parquet", "evaluation/test_metrics.json",
)


def _list(client, prefix: str) -> list[str]:
    return sorted(
        item["Key"][len(prefix):]
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
        for item in page.get("Contents", [])
    )


def _sha256(client, key: str) -> str:
    digest = hashlib.sha256()
    for block in client.get_object(Bucket=BUCKET, Key=key)["Body"].iter_chunks(1 << 20):
        digest.update(block)
    return digest.hexdigest()


def _verify(client, prefix: str, paths: list[str]) -> dict:
    """Согласованность артефактов исполнения; любое расхождение — отказ без публикации."""
    missing = [p for p in REQUIRED if p not in paths]
    if missing:
        raise RuntimeError("нет обязательных файлов: " + ", ".join(missing))
    if any(p.endswith("/") for p in paths):
        raise RuntimeError("в результате остались ключи-каталоги")
    get = lambda name: json.loads(client.get_object(Bucket=BUCKET, Key=prefix + name)["Body"].read())
    selected = get("selection/selected.json")
    manifest = get("selection/bundle/manifest.json")
    if not (model_id_of(manifest["files"]) == manifest["model_id"] == selected["model_id"]):
        raise RuntimeError("model_id комплекта и selected.json расходятся")
    for entry in manifest["files"]:
        if _sha256(client, f"{prefix}selection/bundle/{entry['path']}") != entry["sha256"]:
            raise RuntimeError(f"хеш {entry['path']} не совпадает с манифестом комплекта")
    experiments = get("selection/experiments.json")
    child = {e["experiment_id"]: e["mlflow_run_id"] for e in experiments["candidates"]}
    if child.get(selected["experiment_id"]) != selected["mlflow_run_id"]:
        raise RuntimeError("mlflow_run_id выбранного варианта расходится с experiments.json")
    # Размеры частей: число строк в Parquet = n из манифеста примеров.
    examples = get("examples/manifest.json")
    for snapshot in examples["snapshots"]:
        table = read_parquet_prefix(client, f"{prefix}examples/{snapshot['split']}/")
        rows = 0 if table is None else table.num_rows
        if table is None or rows != snapshot["n"]:
            raise RuntimeError(f"часть {snapshot['split']}: {rows} строк в Parquet, в манифесте {snapshot['n']}")
    # Test-метрики пересчитываются по сохранённым прогнозам.
    predictions = read_parquet_prefix(client, prefix + "evaluation/test_predictions.parquet").to_pylist()
    for record in get("evaluation/test_metrics.json")["records"]:
        rows = [r for r in predictions if r["experiment_id"] == record["experiment_id"]
                and (record["group"] == "all" or r["in_slice"])]
        fresh = group_metrics(np.array([r["label"] for r in rows]), np.array([r["probability"] for r in rows]))
        for name in ("n", "n_positive"):
            if fresh[name] != record[name]:
                raise RuntimeError(f"test-метрика {name} не пересчитывается: {record['role']}/{record['group']}")
        for name in ("log_loss", "roc_auc"):
            if (fresh[name] is None) != (record[name] is None) or (
                fresh[name] is not None and abs(fresh[name] - record[name]) > TOLERANCE
            ):
                raise RuntimeError(f"test-метрика {name} не пересчитывается: {record['role']}/{record['group']}")
    return selected


def run(ctx: RunContext) -> None:
    from hw3.tracking import Tracker

    client = s3_client()
    prefix = ctx.prefix
    paths = [p for p in _list(client, prefix) if p != "result.json"]
    selected = _verify(client, prefix, paths)

    # MLflow: метки результата и завершение parent. Раньше записи ready в S3: при сбое
    # здесь новый результат не появляется, повтор стадии возобновляет те же run.
    result_uri = f"s3://{BUCKET}/{prefix}result.json"
    tracker = Tracker(ctx)
    parent_id = tracker.parent()
    tracker.client.log_batch(parent_id, tags=tracker._tags({
        "selected_experiment_id": selected["experiment_id"], "model_id": selected["model_id"],
        "result_uri": result_uri, "status": "ready",
    }))
    tracker.finish(parent_id)

    result = {
        "contract_version": "hw3-temporal-v1", "execution_id": ctx.execution_id,
        "submission_sha": ctx.request["submission_sha"], "input_sha256": ctx.request["input_sha256"],
        "model_id": selected["model_id"], "parent_mlflow_run_id": parent_id, "status": "ready",
        "files": [{"path": p, "sha256": _sha256(client, prefix + p)} for p in paths],
    }
    body = dumps(result).encode("utf-8")
    put_bytes(client, prefix + "result.json", body, "application/json")
    pointer = {"execution_id": ctx.execution_id, "result_uri": result_uri,
               "sha256": hashlib.sha256(body).hexdigest()}
    put_bytes(client, "current.json", dumps(pointer).encode("utf-8"), "application/json")  # последним
    print(f"ready: {result_uri}, файлов {len(paths)}, model_id {selected['model_id'][:12]}…")
````

### `hw3/requirements.lock`

````text
adal==1.2.7
adlfs==2024.12.0
aiobotocore==2.19.0
aiofiles==23.2.1
aiohappyeyeballs==2.4.4
aiohttp==3.11.11
aioitertools==0.12.0
aiomysql==0.2.0
aiosignal==1.3.2
aiosqlite==0.20.0
alembic==1.14.1
amqp==5.3.1
annotated-doc==0.0.5
annotated-types==0.7.0
anyio==4.8.0
apache-airflow==2.10.5
apache-airflow-providers-amazon==9.2.0
apache-airflow-providers-celery==3.10.0
apache-airflow-providers-cncf-kubernetes==10.1.0
apache-airflow-providers-common-compat==1.3.0
apache-airflow-providers-common-io==1.5.0
apache-airflow-providers-common-sql==1.21.0
apache-airflow-providers-docker==4.0.0
apache-airflow-providers-elasticsearch==6.0.0
apache-airflow-providers-fab==1.5.2
apache-airflow-providers-ftp==3.12.0
apache-airflow-providers-google==12.0.0
apache-airflow-providers-grpc==3.7.0
apache-airflow-providers-hashicorp==4.0.0
apache-airflow-providers-http==5.0.0
apache-airflow-providers-imap==3.8.0
apache-airflow-providers-microsoft-azure==12.0.0
apache-airflow-providers-mysql==6.0.0
apache-airflow-providers-odbc==4.9.0
apache-airflow-providers-openlineage==2.0.0
apache-airflow-providers-postgres==6.0.0
apache-airflow-providers-redis==4.0.0
apache-airflow-providers-sendgrid==4.0.0
apache-airflow-providers-sftp==5.0.0
apache-airflow-providers-slack==9.0.0
apache-airflow-providers-smtp==1.9.0
apache-airflow-providers-snowflake==6.0.0
apache-airflow-providers-sqlite==4.0.0
apache-airflow-providers-ssh==4.0.0
apispec==6.8.1
argcomplete==3.5.3
asgiref==3.8.1
asn1crypto==1.5.1
asyncpg==0.30.0
asyncssh==2.19.0
attrs==25.1.0
Authlib==1.3.1
azure-batch==14.2.0
azure-common==1.1.28
azure-core==1.32.0
azure-cosmos==4.9.0
azure-datalake-store==0.0.53
azure-identity==1.19.0
azure-keyvault-secrets==4.9.0
azure-kusto-data==4.6.3
azure-mgmt-containerinstance==10.1.0
azure-mgmt-containerregistry==10.3.0
azure-mgmt-core==1.5.0
azure-mgmt-cosmosdb==9.7.0
azure-mgmt-datafactory==9.1.0
azure-mgmt-datalake-nspkg==3.0.1
azure-mgmt-datalake-store==0.5.0
azure-mgmt-nspkg==3.0.2
azure-mgmt-resource==23.2.0
azure-mgmt-storage==22.0.0
azure-nspkg==3.0.2
azure-servicebus==7.13.0
azure-storage-blob==12.24.1
azure-storage-file-datalake==12.18.1
azure-storage-file-share==12.20.1
azure-synapse-artifacts==0.19.0
azure-synapse-spark==0.7.0
babel==2.17.0
backoff==2.2.1
bcrypt==4.2.1
beautifulsoup4==4.13.0
billiard==4.2.1
blinker==1.9.0
boto3==1.36.3
botocore==1.36.3
cachelib==0.9.0
cachetools==5.5.1
cattrs==24.1.2
celery==5.4.0
certifi==2025.1.31
cffi==1.17.1
chardet==5.2.0
charset-normalizer==3.4.1
click==8.1.8
click-didyoumean==0.3.1
click-plugins==1.1.1
click-repl==0.3.0
clickclick==20.10.2
cloudpickle==3.1.1
colorama==0.4.6
colorlog==6.9.0
ConfigUpdater==3.2
connexion==2.14.2
contourpy==1.3.3
cron-descriptor==1.4.5
croniter==6.0.0
cryptography==42.0.8
cycler==0.12.1
databricks-sdk==0.72.0
db-dtypes==1.4.0
decorator==5.1.1
Deprecated==1.2.18
dill==0.3.9
distlib==0.3.9
dnspython==2.7.0
docker==7.1.0
docstring_parser==0.16
elastic-transport==8.17.0
elasticsearch==8.17.1
email_validator==2.2.0
eventlet==0.39.0
fastapi==0.141.1
filelock==3.17.0
Flask==2.2.5
Flask-AppBuilder==4.5.2
Flask-Babel==2.0.0
Flask-Caching==2.3.0
Flask-JWT-Extended==4.7.1
Flask-Limiter==3.10.1
Flask-Login==0.6.3
Flask-Session==0.5.0
Flask-SQLAlchemy==2.5.1
Flask-WTF==1.2.2
flower==2.0.1
fonttools==4.67.0
frozenlist==1.5.0
fsspec==2025.2.0
gcloud-aio-auth==5.3.2
gcloud-aio-bigquery==7.1.0
gcloud-aio-storage==9.3.0
gcsfs==2025.2.0
gevent==24.11.1
gitdb==4.0.12
GitPython==3.1.44
google-ads==25.1.0
google-analytics-admin==0.23.3
google-api-core==2.24.1
google-api-python-client==2.160.0
google-auth==2.38.0
google-auth-httplib2==0.2.0
google-auth-oauthlib==1.2.1
google-cloud-aiplatform==1.79.0
google-cloud-alloydb==0.4.1
google-cloud-appengine-logging==1.5.0
google-cloud-audit-log==0.3.0
google-cloud-automl==2.15.0
google-cloud-batch==0.17.33
google-cloud-bigquery==3.20.1
google-cloud-bigquery-datatransfer==3.18.0
google-cloud-bigtable==2.28.1
google-cloud-build==3.29.0
google-cloud-compute==1.24.0
google-cloud-container==2.55.1
google-cloud-core==2.4.1
google-cloud-datacatalog==3.24.1
google-cloud-dataflow-client==0.8.15
google-cloud-dataform==0.5.14
google-cloud-dataplex==2.6.0
google-cloud-dataproc==5.16.0
google-cloud-dataproc-metastore==1.17.0
google-cloud-dlp==3.26.0
google-cloud-kms==3.2.2
google-cloud-language==2.16.0
google-cloud-logging==3.11.4
google-cloud-memcache==1.11.0
google-cloud-monitoring==2.26.0
google-cloud-orchestration-airflow==1.16.1
google-cloud-os-login==2.16.0
google-cloud-pubsub==2.28.0
google-cloud-redis==2.17.0
google-cloud-resource-manager==1.14.0
google-cloud-run==0.10.14
google-cloud-secret-manager==2.22.1
google-cloud-spanner==3.51.0
google-cloud-speech==2.30.0
google-cloud-storage==2.19.0
google-cloud-storage-transfer==1.15.0
google-cloud-tasks==2.18.0
google-cloud-texttospeech==2.24.0
google-cloud-translate==3.19.0
google-cloud-videointelligence==2.15.0
google-cloud-vision==3.9.0
google-cloud-workflows==1.16.0
google-crc32c==1.6.0
google-re2==1.1.20240702
google-resumable-media==2.7.2
googleapis-common-protos==1.66.0
graphene==3.4.3
graphql-core==3.2.6
graphql-relay==3.2.0
graphviz==0.20.3
greenlet==3.1.1
grpc-google-iam-v1==0.14.0
grpc-interceptor==0.15.4
grpcio==1.70.0
grpcio-gcp==0.2.2
grpcio-status==1.62.3
gunicorn==23.0.0
h11==0.14.0
h2==4.2.0
hpack==4.1.0
httpcore==1.0.7
httplib2==0.22.0
httpx==0.27.0
humanize==4.11.0
hvac==2.3.0
hyperframe==6.1.0
idna==3.10
ijson==3.3.0
immutabledict==4.2.1
importlib-metadata==6.11.0
inflection==0.5.1
isodate==0.7.2
itsdangerous==2.2.0
Jinja2==3.1.5
jmespath==0.10.0
joblib==1.4.2
json-merge-patch==0.2
jsonpath-ng==1.7.0
jsonschema==4.23.0
jsonschema-specifications==2024.10.1
kiwisolver==1.5.1
kombu==5.4.2
kubernetes==30.1.0
kubernetes_asyncio==30.1.0
lazy-object-proxy==1.10.0
ldap3==2.9.1
limits==4.0.1
linkify-it-py==2.0.3
lockfile==0.12.2
looker-sdk==25.0.0
lxml==5.3.0
Mako==1.3.8
Markdown==3.7
markdown-it-py==3.0.0
MarkupSafe==3.0.2
marshmallow==3.26.0
marshmallow-oneofschema==3.1.1
marshmallow-sqlalchemy==0.28.2
matplotlib==3.11.2
mdit-py-plugins==0.4.2
mdurl==0.1.2
methodtools==0.4.7
microsoft-kiota-abstractions==1.3.3
microsoft-kiota-authentication-azure==1.1.0
microsoft-kiota-http==1.3.3
microsoft-kiota-serialization-json==1.0.0
microsoft-kiota-serialization-text==1.0.0
mlflow==2.22.0
mlflow-skinny==2.22.0
more-itertools==10.6.0
msal==1.31.1
msal-extensions==1.2.0
msgraph-core==1.2.1
msrest==0.7.1
msrestazure==0.6.4.post1
multidict==6.1.0
mysql-connector-python==9.2.0
mysqlclient==2.2.7
numpy==1.26.4
oauthlib==3.2.2
openlineage-integration-common==1.27.0
openlineage-python==1.27.0
openlineage_sql==1.27.0
opentelemetry-api==1.27.0
opentelemetry-exporter-otlp==1.27.0
opentelemetry-exporter-otlp-proto-common==1.27.0
opentelemetry-exporter-otlp-proto-grpc==1.27.0
opentelemetry-exporter-otlp-proto-http==1.27.0
opentelemetry-proto==1.27.0
opentelemetry-sdk==1.27.0
opentelemetry-semantic-conventions==0.48b0
ordered-set==4.1.0
packaging==24.2
pandas==2.1.4
pandas-gbq==0.26.1
paramiko==3.5.0
pathspec==0.12.1
pendulum==3.0.0
pillow==13.0.0
pip==25.0
platformdirs==4.3.6
pluggy==1.5.0
ply==3.11
portalocker==2.10.1
prison==0.2.1
prometheus_client==0.21.1
prompt_toolkit==3.0.50
propcache==0.2.1
proto-plus==1.26.0
protobuf==4.25.6
psutil==6.1.1
psycopg2-binary==2.9.10
py4j==0.10.9.7
pyarrow==19.0.0
pyasn1==0.6.1
pyasn1_modules==0.4.0
PyAthena==3.12.2
pycparser==2.22
pydantic==2.10.6
pydantic_core==2.27.2
pydata-google-auth==1.9.1
Pygments==2.19.1
PyJWT==2.10.1
PyMySQL==1.1.1
PyNaCl==1.5.0
pyodbc==5.2.0
pyOpenSSL==24.3.0
pyparsing==3.2.1
pyspark==3.5.4
python-daemon==3.1.2
python-dateutil==2.9.0.post0
python-dotenv==1.0.1
python-http-client==3.3.7
python-ldap==3.4.4
python-nvd3==0.16.0
python-slugify==8.0.4
python3-saml==1.16.0
pytz==2025.1
PyYAML==6.0.2
redis==5.2.1
redshift-connector==2.1.5
referencing==0.36.2
requests==2.32.3
requests-oauthlib==1.3.1
requests-toolbelt==1.0.0
rfc3339-validator==0.1.4
rich==13.9.4
rich-argparse==1.6.0
rpds-py==0.22.3
rsa==4.9
s3transfer==0.11.2
scikit-learn==1.5.2
scipy==1.14.1
scramp==1.4.5
sendgrid==6.11.0
setproctitle==1.3.4
setuptools==75.8.0
shapely==2.0.7
six==1.17.0
slack_sdk==3.34.0
smmap==5.0.2
sniffio==1.3.1
snowflake-connector-python==3.13.2
snowflake-sqlalchemy==1.7.3
sortedcontainers==2.4.0
soupsieve==2.6
SQLAlchemy==1.4.54
sqlalchemy-bigquery==1.12.1
SQLAlchemy-JSONField==1.0.2
sqlalchemy-spanner==1.8.0
SQLAlchemy-Utils==0.41.2
sqlparse==0.5.3
sshtunnel==0.4.0
starkbank-ecdsa==2.2.0
starlette==1.10.0
statsd==4.0.1
std-uritemplate==2.0.1
tabulate==0.9.0
tenacity==9.0.0
termcolor==2.5.0
text-unidecode==1.3
threadpoolctl==3.7.0
time-machine==2.16.0
tomlkit==0.13.2
tornado==6.4.2
typing_extensions==4.12.2
typing-inspection==0.4.2
tzdata==2025.1
uc-micro-py==1.0.3
universal_pathlib==0.2.6
uritemplate==4.1.1
urllib3==2.3.0
uv==0.5.24
uvicorn==0.54.0
vine==5.1.0
virtualenv==20.29.1
watchtower==3.3.1
wcwidth==0.2.13
websocket-client==1.8.0
Werkzeug==2.2.3
wirerope==1.0.0
wrapt==1.17.2
WTForms==3.2.1
xmlsec==1.3.14
yarl==1.18.3
zipp==3.21.0
zope.event==5.0
zope.interface==7.2
````

