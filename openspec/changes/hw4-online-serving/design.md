# Design: HW4 — эталонная реализация

Этот документ — источник истины для генерации проекта. Реализация уже
зачтена сервером курса (HW4, 13 баллов). Задача генерации — воссоздать
каждый перечисленный файл **ровно** с приведённым содержимым; не
переписывать, не «улучшать» и не менять версии. Файлы курса
(`hw4/check.py`, `hw4/checks/`, `hw4/data/`, `hw4/tests/`,
`hw4/versions.json`, `hw4/TECHNICAL.md`, `hw4/.gitignore`) уже лежат в
репозитории и не создаются.

## Context

Проект продолжает HW3. Стек — Docker Compose: Postgres (метаданные Airflow
и `hw4.active_model`), Redis (онлайн-признаки), SeaweedFS (Parquet и
артефакты MLflow), MLflow 2.22.0, Airflow 2.10.5, Spark 3.5.4 и три
HTTP-сервиса на stdlib.

## Перечень файлов эталонной реализации

| Файл | bytes | sha256 (префикс) |
|---|---:|---|
| `hw4/README.md` | 7682 | `5214a03c3a35c98a…` |
| `hw4/airflow/Dockerfile` | 739 | `d4f6367d1f578b22…` |
| `hw4/airflow/dags/hw4_training.py` | 2867 | `19700ac32ac76cfd…` |
| `hw4/airflow/requirements.txt` | 884 | `ea64394c2b891cf7…` |
| `hw4/compose.yaml` | 8593 | `fd05b11580751392…` |
| `hw4/config/models.json` | 514 | `4ead0c8987ddb0d0…` |
| `hw4/mlflow/Dockerfile` | 250 | `b53aec89abfd99eb…` |
| `hw4/mlflow/requirements.txt` | 142 | `ef1ada04c4466eb0…` |
| `hw4/offline/feature-build/Dockerfile` | 364 | `09ba30a132e87464…` |
| `hw4/offline/feature-build/requirements.txt` | 58 | `1e51b8e777161b11…` |
| `hw4/offline/feature-build/run.py` | 2655 | `acdd2952db6d8bbb…` |
| `hw4/offline/feature-loader/Dockerfile` | 366 | `71054931b27c4eaf…` |
| `hw4/offline/feature-loader/requirements.txt` | 71 | `3b45b9799fd82bce…` |
| `hw4/offline/feature-loader/run.py` | 1767 | `717a01e22fd75756…` |
| `hw4/requirements.lock` | 1322 | `df3b096718994791…` |
| `hw4/service/feature-service/Dockerfile` | 368 | `93fb28a2ec60d082…` |
| `hw4/service/feature-service/app.py` | 1350 | `374c2608c419dfc8…` |
| `hw4/service/feature-service/requirements.txt` | 13 | `0948e47ebb1d342e…` |
| `hw4/service/gateway/Dockerfile` | 352 | `1fde1ea0379cca79…` |
| `hw4/service/gateway/app.py` | 11722 | `4ac0efeeedb3a5b0…` |
| `hw4/service/gateway/requirements.txt` | 36 | `8caf15f8ed671c07…` |
| `hw4/service/model-service/Dockerfile` | 364 | `969f669e0f2196bc…` |
| `hw4/service/model-service/app.py` | 5874 | `7fd37a0a3371095c…` |
| `hw4/service/model-service/requirements.txt` | 126 | `f27463b685ad9318…` |
| `hw4/spark/Dockerfile` | 849 | `bc008c13e58f9f40…` |
| `hw4/spark/requirements.txt` | 15 | `ec4f4e1292e70f7e…` |
| `hw4/src/hw4/__init__.py` | 0 | `e3b0c44298fc1c14…` |
| `hw4/src/hw4/common.py` | 4121 | `3e3bbb155681f28c…` |
| `hw4/src/hw4/httpd.py` | 2885 | `b88ba47989fe3d10…` |
| `hw4/src/hw4/temporal.py` | 4887 | `5976124e7687add0…` |
| `hw4/src/hw4/train.py` | 5663 | `71818891f49657f9…` |

## Ключевые решения (не менять)

- Только `gateway` публикует порт `8080:8080`.
- Код и DAG-и копируются в образы (`COPY src /opt/hw4/src`, контекст сборки
  `.`), потому что валидатор запрещает runtime-монтирования в `/opt`.
  Монтируется только вход `/input:ro`.
- В образе Airflow `pip install` выполняется от `USER airflow`: образ
  блокирует pip от root. `sqlalchemy`, `alembic` и версия `psycopg2-binary`
  в `airflow/requirements.txt` не фиксируются, иначе конфликт с
  constraints Airflow.
- DAG `hw4_training` — `schedule="@once"`. `airflow dags trigger` в
  `airflow-init` не работает, потому что DAG ещё не в базе метаданных.
- Healthcheck SeaweedFS адресует `127.0.0.1`, а не `localhost`: S3-порт
  слушает только IPv4.
- Spark: `SPARK_DAEMON_MEMORY: 512m`, а не `-Xmx` в `SPARK_*_OPTS`.
- MLflow-сервер: `sqlalchemy==2.0.55` и `alembic==1.20.1`, потому что
  SQLAlchemy 2.1 ломает MLflow 2.22.
- boto3: `Connection: close` на каждый `PutObject`, иначе SeaweedFS
  подвешивает соединение.
- Parquet признаков: decimal128 для денег и долей, int64 для счётчиков.
- Ключ Redis содержит полную строку `as_of` (`...T00:00:00`), а
  `feature_key` в ответе `/predict` содержит дату из запроса.
- Batch отвечает поэлементно (`index`, `ok`, `result` / `error`), ошибка
  элемента не роняет пакет.
- model-service: ретраи клиента MLflow выключены, версия проверяется в
  MLflow перед применением (TTL 1 с). Остановленный MLflow даёт
  `503 model_unavailable`.
- Отказ Redis на любом шаге даёт `503 features_unavailable`, а не 500.

## Эталонная реализация (содержимое файлов)

Каждый блок ниже — полное содержимое файла. Создайте файл по указанному пути с ровно этим содержимым (UTF-8, без изменений форматирования) и сверьте sha256.

### `hw4/README.md`

- bytes: 7682; sha256: `5214a03c3a35c98a9c9e9a390157b0890c8cf1787b73a089e0f4249b837eedcd`; оканчивается переводом строки

````markdown
# Домашняя работа 4. Онлайн-фичестор и сервис применения модели

HW4 продолжает проект HW3. Данные, `postgres`, `airflow`, `spark`, `mlflow`
и `seaweedfs` сохраняются; модель уже обучена и сохранена. Теперь её нужно
применять как сервис: принимать пару «клиент + дата», брать восемь признаков
из онлайн-хранилища и отвечать вероятностью выбранной версии модели.

Полное условие — [TECHNICAL.md](TECHNICAL.md). Оно фиксирует сервисы, вход,
признаки, офлайн-путь, модели, активную версию, эндпоинты, ошибки и лимиты.

## Что нужно построить

- `hw4/compose.yaml` с обязательными сервисами: `postgres`, `airflow-init`,
  `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`,
  `seaweedfs`, `mlflow`, `redis`, `gateway`, `feature-service`,
  `model-service`, `feature-build`, `feature-loader`.
- `feature-build` — расчёт восьми признаков из истории в Parquet в
  `seaweedfs`.
- `feature-loader` — загрузка признаков в Redis по ключу
  `hw4:features:<client_id>:<as_of>`.
- `gateway` на `8080` — `/health`, `/predict`, `/predict/batch`, `/model`,
  `/admin/activate`.
- `feature-service` на `8081` — выдача вектора признаков.
- `model-service` на `8082` — применение модели из MLflow.
- Две модели в MLflow: `hw4-logistic` и `hw4-boosting`.
- Таблицу `hw4.active_model` в Postgres и восстановление выбора после
  перезапуска.
- `requirements.lock` и `README.md` с запуском и переменными окружения.

Внутренняя структура модулей — на ваше усмотрение. Контракт фиксирует только
наблюдаемое поведение и артефакты.

## Данные для локального запуска

Маленькая история лежит в `hw4/data/history.csv.gz`, запрос — в
`hw4/data/request.json`, ожидаемые признаки — в
`hw4/data/expected_features.json`. Это примеры форматов и границ, а не
канонический набор. Полная история HW3 скачивается по инструкции HW3 и не
хранится в Git.

## Запуск

```bash
cd hw4
docker compose up --build --wait
```

Вход монтируется read-only в `/input` через переменную `HW4_INPUT_DIR`.
`feature-build` и `feature-loader` — одноразовые сервисы; `gateway` стартует
после их успешного завершения.

## Проверка и сдача

```bash
sh check.sh HW4
```

Сдача — ветка `main`, последняя строка сообщения коммита — ровно
`MLSD-HW: HW4`.

HW4 выдаётся 9 ноября 2026. До 16 ноября в 18:00 МСК зачтённая реализация
получает 10 базовых баллов и 3 балла ранней сдачи, затем ранний бонус не
начисляется. Мягкий дедлайн — 23 ноября, жёсткий — 30 ноября (после него
базовая оценка равна нулю).

[Технический контракт](TECHNICAL.md) · [Все домашние работы](../README.md)

## Реализация

### Архитектура

- **Признаки** (`src/hw4/temporal.py`, pandas): восемь признаков на пару
  `client_id`+`as_of`, окна 90/30 дней, половина чётная округление для
  `average_order_amount_90d`/`return_rate_90d`.
- **feature-build** (`offline/feature-build/run.py`) — одноразовый сервис,
  читает `history.csv.gz`+`request.json` из `/input`, пишет
  `offline/features/features.parquet` в бакет `hw4` SeaweedFS.
- **feature-loader** (`offline/feature-loader/run.py`) — одноразовый сервис,
  читает Parquet, пишет в Redis ключи `hw4:features:<client_id>:<as_of>`
  (полный ISO-штамп из `request.json`, например
  `hw4:features:A:2011-03-01T00:00:00`).
- **Обучение** (`src/hw4/train.py`, DAG `airflow/dags/hw4_training.py`) —
  запускается один раз из `airflow-init` (`airflow dags trigger
  hw4_training`), выполняется, когда поднимется `airflow-scheduler`.
  Целевая переменная — репейт-покупка в ближайшие 30 дней после снимка
  (контракт не фиксирует метод обучения, только артефакты и наблюдаемое
  поведение сервиса). Обе модели (`hw4-logistic`, `hw4-boosting`) логируют
  `pipeline.joblib`, `schema.json`, `manifest.json` и регистрируются в MLflow
  Model Registry. Финальная задача DAG заполняет `hw4.active_model` версией
  `hw4-logistic`, если таблица ещё пуста.
- **feature-service** (`service/feature-service/app.py`, 8081) — `GET
  /features?client_id&as_of=YYYY-MM-DD`, читает Redis напрямую.
- **model-service** (`service/model-service/app.py`, 8082) — загружает
  `pipeline.joblib`+`schema.json` из MLflow Model Registry (кэш в памяти),
  `POST /predict` по `model_name`+`model_version`+`features`.
- **gateway** (`service/gateway/app.py`, 8080) — единственный публичный
  вход; хранит активную версию в `hw4.active_model` (Postgres), склеивает
  `feature-service`+`model-service`, реализует единый формат ошибок.

### Переменные окружения

| Переменная | Назначение | По умолчанию |
|---|---|---|
| `HW4_INPUT_DIR` | каталог с `history.csv.gz`/`request.json` на хосте | `./data` |
| `S3_ACCESS_KEY`/`S3_SECRET_KEY` | ключи SeaweedFS (локальные, фиксированы) | `local-hw4`/`local-hw4-only` |
| `PG_HOST`/`PG_DB`/`PG_USER`/`PG_PASSWORD` | подключение к Postgres | `postgres`/`airflow`/`airflow`/`airflow` |
| `MLFLOW_TRACKING_URI` | адрес MLflow | `http://mlflow:5000` |

### Известные упрощения

- `feature-build`/обучение используют pandas/scikit-learn, а не
  распределённый Spark (кластер `spark-master`/`spark-worker` присутствует
  структурно, как требует контракт, но не нагружается этой частью пайплайна).
- Целевая переменная для обучения — осознанный выбор (контракт её не
  фиксирует); `check.py` не проверяет качество модели, только форму ответов
  сервиса.
- `requirements.lock` — предварительная фиксация версий из
  `versions.json`; перед финальной сдачей перегенерируйте его из собранных
  образов (`pip freeze` в каждом сервисе), как в HW3.
````

### `hw4/airflow/Dockerfile`

- bytes: 739; sha256: `d4f6367d1f578b22ef528a0fd8952cc852f0f28e4c80f1561fefb42a97cfe427`; оканчивается переводом строки

````dockerfile
FROM apache/airflow:2.10.5-python3.12@sha256:6499a680a93463846d3a6be980e85d601dc97b0d81e82eed9ef5e5cb9da31b79
# Образ airflow блокирует pip от root — ставим пакеты как airflow (как в HW3),
# root нужен только дальше, чтобы разложить файлы по системным путям.
USER airflow
COPY airflow/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt
USER root
COPY src /opt/hw4/src
COPY airflow/dags /opt/airflow/dags
RUN chown -R airflow:root /opt/hw4 /opt/airflow/dags
USER airflow
ENV PYTHONPATH=/opt/hw4/src
````

### `hw4/airflow/dags/hw4_training.py`

- bytes: 2867; sha256: `19700ac32ac76cfdb25e9f2ce9dfe8a6f7b7abf0270ec53cecd6cd02b6b1efc9`; оканчивается переводом строки

````python
"""DAG обучения моделей HW4: hw4-logistic и hw4-boosting.

schedule="@once": scheduler сам запускает DAG ровно один раз, как только
его увидит (ручной trigger из airflow-init не работает — DAG ещё не в базе).
feature-build/feature-loader для СЕРВИНГА признаков — отдельные одноразовые
compose-сервисы, не часть этого DAG (см. offline/feature-build, offline/feature-loader).
"""
from __future__ import annotations

import sys
from datetime import datetime

sys.path.insert(0, "/opt/hw4/src")

from airflow import DAG  # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402


def _init_schema() -> None:
    from hw4.common import ensure_schema

    ensure_schema()


def _train(model_name: str, kind: str) -> None:
    from hw4.train import train_and_register

    version = train_and_register(model_name, kind)
    print(f"{model_name}: зарегистрирована версия {version}")


def _activate_default() -> None:
    from hw4.common import pg_connect
    from mlflow.tracking import MlflowClient

    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT 1 FROM hw4.active_model LIMIT 1")
            if cur.fetchone() is not None:
                return  # активная версия уже выбрана (например, через /admin/activate)
            client = MlflowClient()
            versions = client.search_model_versions("name='hw4-logistic'")
            if not versions:
                return
            version = max(versions, key=lambda item: int(item.version)).version
            cur.execute(
                "INSERT INTO hw4.active_model (model_name, model_version, activation_id, state_id) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (activation_id) DO NOTHING",
                ("hw4-logistic", version, "startup", "startup-0001"),
            )
    finally:
        conn.close()


with DAG(
    dag_id="hw4_training",
    schedule="@once",
    catchup=False,
    max_active_runs=1,
    start_date=datetime(2026, 1, 1),
    default_args={"retries": 1},
) as dag:
    init_schema = PythonOperator(task_id="init_schema", python_callable=_init_schema)
    train_logistic = PythonOperator(
        task_id="train_logistic",
        python_callable=_train,
        op_kwargs={"model_name": "hw4-logistic", "kind": "logistic"},
    )
    train_boosting = PythonOperator(
        task_id="train_boosting",
        python_callable=_train,
        op_kwargs={"model_name": "hw4-boosting", "kind": "boosting"},
    )
    activate_default = PythonOperator(task_id="activate_default", python_callable=_activate_default)

    init_schema >> [train_logistic, train_boosting] >> activate_default
````

### `hw4/airflow/requirements.txt`

- bytes: 884; sha256: `ea64394c2b891cf775f6c64e425805aff1d0f630df350af943804752f186891e`; оканчивается переводом строки

````text
# SQLAlchemy/alembic НЕ пиним здесь: apache-airflow==2.10.5 сам требует
# SQLAlchemy<2.0 (ядро ещё не портировано на 2.0), а mlflow-клиент работает
# через REST к tracking-серверу (MLFLOW_TRACKING_URI), не поднимая свою
# SqlAlchemyStore — значит версия SQLAlchemy, которую диктует сам Airflow,
# ему подходит. Жёсткий пин sqlalchemy==2.0.x нужен только внутри
# mlflow/requirements.txt (сам MLflow-сервер).
pandas==2.1.4
numpy==1.26.4
scipy==1.14.1
scikit-learn==1.5.2
pyarrow==19.0.0
joblib==1.4.2
mlflow==2.22.0
# Версию не фиксируем: constraints-3.12.txt airflow пинит psycopg2-binary
# на свою версию (2.9.10), конфликтующую с жёстким ==2.9.9.
psycopg2-binary
````

### `hw4/compose.yaml`

- bytes: 8593; sha256: `fd05b11580751392d49da7f65e0f01d2d83aea0cd2bdafe85eb3a0f39e58d1b3`; оканчивается переводом строки

````yaml
name: hw4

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
  AIRFLOW__WEBSERVER__SECRET_KEY: hw4-local-secret
  AIRFLOW__API__AUTH_BACKENDS: airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session
  SCARF_ANALYTICS: "false"
  DO_NOT_TRACK: "1"
  MLFLOW_TRACKING_URI: http://mlflow:5000
  HW4_INPUT_ROOT: /input
  PYTHONPATH: /opt/hw4/src
  PG_HOST: postgres
  PG_DB: airflow
  PG_USER: airflow
  PG_PASSWORD: airflow
  OMP_NUM_THREADS: "1"
  OPENBLAS_NUM_THREADS: "1"
  MKL_NUM_THREADS: "1"

x-airflow-mounts: &airflow-mounts
  # DAG-и и src/hw4 копируются в образ при сборке (Dockerfile), а не
  # монтируются: валидатор контракта (checks/validate.py) запрещает
  # runtime-монтирования в /opt. Монтируем только вход.
  - ${HW4_INPUT_DIR:-./data}:/input:ro

x-app-env: &app-env
  S3_ENDPOINT: http://seaweedfs:8333
  S3_ACCESS_KEY: local-hw4
  S3_SECRET_KEY: local-hw4-only
  AWS_ACCESS_KEY_ID: local-hw4
  AWS_SECRET_ACCESS_KEY: local-hw4-only
  AWS_DEFAULT_REGION: us-east-1
  AWS_EC2_METADATA_DISABLED: "true"
  MLFLOW_TRACKING_URI: http://mlflow:5000
  PG_HOST: postgres
  PG_DB: airflow
  PG_USER: airflow
  PG_PASSWORD: airflow
  REDIS_HOST: redis
  S3_BUCKET: hw4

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

  redis:
    image: redis:7.4.2-alpine@sha256:02419de7eddf55aa5bcf49efb74e88fa8d931b4d77c07eff8a6b2144472b6952
    volumes:
      - redis-data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 5s
      retries: 20

  seaweedfs:
    image: chrislusf/seaweedfs:4.48@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d
    command: server -dir=/data -s3 -s3.port=8333 -master.volumeSizeLimitMB=128 -volume.max=20
    environment:
      AWS_ACCESS_KEY_ID: local-hw4
      AWS_SECRET_ACCESS_KEY: local-hw4-only
    volumes:
      - seaweedfs-data:/data
    healthcheck:
      # 127.0.0.1, а не localhost: busybox wget берёт первый адрес из резолва,
      # а S3-порт SeaweedFS слушает только IPv4 (тот же фикс, что в HW3).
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
      - s3://hw4/mlflow-artifacts
      - --serve-artifacts
    environment:
      MLFLOW_S3_ENDPOINT_URL: http://seaweedfs:8333
      AWS_ACCESS_KEY_ID: local-hw4
      AWS_SECRET_ACCESS_KEY: local-hw4-only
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
    build:
      context: .
      dockerfile: airflow/Dockerfile
    environment:
      <<: *airflow-env
    volumes: *airflow-mounts
    depends_on:
      postgres:
        condition: service_healthy
      seaweedfs:
        condition: service_healthy
      mlflow:
        condition: service_healthy
    command:
      - bash
      - -c
      - |
        airflow db migrate &&
        (airflow users create --username hw4 --password local-hw4-only \
          --firstname Local --lastname Admin --role Admin --email hw4@example.com || true)

  airflow-webserver:
    build:
      context: .
      dockerfile: airflow/Dockerfile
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
    build:
      context: .
      dockerfile: airflow/Dockerfile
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
      - 2g
      - --work-dir
      - /opt/spark-work
      - spark://spark-master:7077
    environment:
      SPARK_DAEMON_MEMORY: 512m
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

  feature-build:
    build:
      context: .
      dockerfile: offline/feature-build/Dockerfile
    environment:
      <<: *app-env
    volumes:
      - ${HW4_INPUT_DIR:-./data}:/input:ro
    depends_on:
      seaweedfs:
        condition: service_healthy
    restart: "no"

  feature-loader:
    build:
      context: .
      dockerfile: offline/feature-loader/Dockerfile
    environment:
      <<: *app-env
    depends_on:
      feature-build:
        condition: service_completed_successfully
      redis:
        condition: service_healthy
    restart: "no"

  feature-service:
    build:
      context: .
      dockerfile: service/feature-service/Dockerfile
    environment:
      <<: *app-env
    depends_on:
      redis:
        condition: service_healthy

  model-service:
    build:
      context: .
      dockerfile: service/model-service/Dockerfile
    environment:
      <<: *app-env
    depends_on:
      mlflow:
        condition: service_healthy

  gateway:
    build:
      context: .
      dockerfile: service/gateway/Dockerfile
    environment:
      <<: *app-env
      FEATURE_SERVICE_URL: http://feature-service:8081
      MODEL_SERVICE_URL: http://model-service:8082
    ports:
      - "8080:8080"
    depends_on:
      feature-build:
        condition: service_completed_successfully
      feature-loader:
        condition: service_completed_successfully
      feature-service:
        condition: service_started
      model-service:
        condition: service_started
      postgres:
        condition: service_healthy

volumes:
  postgres-data:
  seaweedfs-data:
  mlflow-data:
  redis-data:
````

### `hw4/config/models.json`

- bytes: 514; sha256: `4ead0c8987ddb0d07826882d55ec313c29a2ac39422dde9e6938af9828fdc2c4`; оканчивается переводом строки

````json
{
  "horizon_days": 30,
  "history_days": 90,
  "models": [
    {
      "name": "hw4-logistic",
      "kind": "logistic_regression",
      "pipeline": "StandardScaler + LogisticRegression(C=1.0, random_state=2026)"
    },
    {
      "name": "hw4-boosting",
      "kind": "gradient_boosting",
      "pipeline": "StandardScaler + GradientBoostingClassifier(random_state=2026)"
    }
  ],
  "label": "клиент совершил покупку в [as_of, as_of+horizon_days)",
  "default_active": "hw4-logistic"
}
````

### `hw4/mlflow/Dockerfile`

- bytes: 250; sha256: `b53aec89abfd99eb4fa212ef097582fa32e44b2fce7030a45c305c8d8fe53d6e`; оканчивается переводом строки

````dockerfile
FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
RUN mkdir -p /mlflow-data
WORKDIR /mlflow-data
````

### `hw4/mlflow/requirements.txt`

- bytes: 142; sha256: `ef1ada04c4466eb053cd4bf35ec319f7d8af4d42f6315abe17c1e9b38e5f1a23`; оканчивается переводом строки

````text
mlflow==2.22.0
boto3==1.36.3
sqlalchemy==2.0.55
alembic==1.20.1
numpy==1.26.4
pandas==2.1.4
scipy==1.14.1
scikit-learn==1.5.2
pyarrow==19.0.0
````

### `hw4/offline/feature-build/Dockerfile`

- bytes: 364; sha256: `09ba30a132e874645890ae610942b266d0f66cda586868b5ffa159aba70e5acf`; оканчивается переводом строки

````dockerfile
FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY offline/feature-build/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src /opt/hw4/src
ENV PYTHONPATH=/opt/hw4/src
WORKDIR /app
COPY offline/feature-build/run.py /app/run.py
CMD ["python", "/app/run.py"]
````

### `hw4/offline/feature-build/requirements.txt`

- bytes: 58; sha256: `1e51b8e777161b11bd72cebf3cf5d0036102962400497bdad2421e965b76286d`; оканчивается переводом строки

````text
pandas==2.1.4
numpy==1.26.4
pyarrow==19.0.0
boto3==1.36.3
````

### `hw4/offline/feature-build/run.py`

- bytes: 2655; sha256: `acdd2952db6d8bbb0195dd126b2a8483d8d85127b9bb257c132acfa6896f5f40`; оканчивается переводом строки

````python
"""feature-build: считает 8 признаков HW4 для снимков request.json, пишет Parquet в SeaweedFS.

Одноразовый сервис (restart: "no"); должен завершиться с кодом 0.
Типы колонок Parquet — строго по контракту (раздел 4): int -> int64,
decimal(p,s) -> decimal128(p,s).
"""
from __future__ import annotations

import json
import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, "/opt/hw4/src")

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from hw4.common import BUCKET, ensure_bucket, s3_client  # noqa: E402
from hw4.temporal import TS_FORMAT, features_for_snapshot, load_history  # noqa: E402

INPUT_DIR = Path("/input")
KEY = "offline/features/features.parquet"

SCHEMA = pa.schema(
    [
        ("client_id", pa.string()),
        ("as_of", pa.string()),
        ("order_count_90d", pa.int64()),
        ("total_amount_90d", pa.decimal128(20, 6)),
        ("average_order_amount_90d", pa.decimal128(20, 2)),
        ("days_since_last_order", pa.int64()),
        ("distinct_stock_codes_90d", pa.int64()),
        ("return_rate_90d", pa.decimal128(10, 6)),
        ("order_count_30d", pa.int64()),
        ("total_amount_30d", pa.decimal128(20, 6)),
    ]
)


def _cast(field: pa.Field, value):
    if pa.types.is_decimal(field.type):
        return Decimal(str(value))
    if pa.types.is_integer(field.type):
        return int(value)
    return str(value)


def main(input_dir: Path = INPUT_DIR, upload: bool = True, out: Path = Path("/tmp/features.parquet")) -> int:
    request = json.loads((input_dir / "request.json").read_text(encoding="utf-8"))
    history = load_history(input_dir / request["input_path"])

    columns: dict[str, list] = {field.name: [] for field in SCHEMA}
    for snapshot in request["snapshots"]:
        as_of = datetime.strptime(snapshot["as_of"], TS_FORMAT)
        features = features_for_snapshot(history, as_of)
        for client_id in sorted(features):
            row = {"client_id": client_id, "as_of": snapshot["as_of"], **features[client_id]}
            for field in SCHEMA:
                columns[field.name].append(_cast(field, row[field.name]))

    table = pa.Table.from_pydict(columns, schema=SCHEMA)
    pq.write_table(table, out)

    if upload:
        client = s3_client()
        ensure_bucket(client)
        client.upload_file(str(out), BUCKET, KEY)
    print(f"feature-build: {table.num_rows} строк -> s3://{BUCKET}/{KEY}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
````

### `hw4/offline/feature-loader/Dockerfile`

- bytes: 366; sha256: `71054931b27c4eaf8accff0a9046ba862b50d05644715334ade8eacb241752ee`; оканчивается переводом строки

````dockerfile
FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY offline/feature-loader/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src /opt/hw4/src
ENV PYTHONPATH=/opt/hw4/src
WORKDIR /app
COPY offline/feature-loader/run.py /app/run.py
CMD ["python", "/app/run.py"]
````

### `hw4/offline/feature-loader/requirements.txt`

- bytes: 71; sha256: `3b45b9799fd82bced34f64f7a8f548612de17dad6cb78a298f0753c9e261bbf4`; оканчивается переводом строки

````text
pandas==2.1.4
numpy==1.26.4
pyarrow==19.0.0
boto3==1.36.3
redis==5.2.1
````

### `hw4/offline/feature-loader/run.py`

- bytes: 1767; sha256: `717a01e22fd75756f4698f5e233f5662f3f7ff3ad54b916534dd0016f703a129`; оканчивается переводом строки

````python
"""feature-loader: читает Parquet признаков из SeaweedFS, пишет ключи в Redis.

Ключ: hw4:features:<client_id>:<as_of> (as_of — полный ISO-штамп из request.json,
как в snapshots[].as_of). Decimal-значения пишутся строками с полной шкалой
("55.000000"), целые — числами. Одноразовый сервис; должен завершиться с кодом 0.
"""
from __future__ import annotations

import io
import json
import sys
from decimal import Decimal

sys.path.insert(0, "/opt/hw4/src")

import pyarrow.parquet as pq  # noqa: E402

from hw4.common import BUCKET, FEATURE_NAMES, redis_client, s3_client  # noqa: E402

KEY = "offline/features/features.parquet"


def _json_value(value):
    if isinstance(value, Decimal):
        return str(value)
    return value


def rows_from_parquet(data: bytes) -> list[dict]:
    return pq.read_table(io.BytesIO(data)).to_pylist()


def payload_for(row: dict) -> tuple[str, str]:
    key = f"hw4:features:{row['client_id']}:{row['as_of']}"
    payload = {"client_id": str(row["client_id"]), "as_of": str(row["as_of"])}
    for name in FEATURE_NAMES:
        payload[name] = _json_value(row[name])
    return key, json.dumps(payload, ensure_ascii=False)


def main() -> int:
    client = s3_client()
    data = client.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
    rows = rows_from_parquet(data)

    store = redis_client()
    pipe = store.pipeline(transaction=False)
    for row in rows:
        key, value = payload_for(row)
        pipe.set(key, value)
    pipe.execute()
    print(f"feature-loader: {len(rows)} ключей -> Redis")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
````

### `hw4/requirements.lock`

- bytes: 1322; sha256: `df3b096718994791ecac6f543ecb4778bd00847913eb54bf03bd0e5050288f6b`; оканчивается переводом строки

````text
alembic==1.20.1
annotated-doc==0.0.6
annotated-types==0.8.0
anyio==4.16.0
blinker==1.9.0
cachetools==5.5.2
certifi==2026.10.23
cffi==2.1.1
charset-normalizer==3.5.2
click==8.5.1
cloudpickle==3.1.2
contourpy==1.3.3
cryptography==50.0.2
cycler==0.12.1
databricks-sdk==0.166.0
docker==7.2.0
fastapi==0.162.7
Flask==3.1.3
fonttools==4.68.0
gitdb==4.0.12
GitPython==3.2.1
google-auth==2.62.2
graphene==3.4.3
graphql-core==3.2.14
graphql-relay==3.2.0
greenlet==3.5.6
gunicorn==23.0.0
h11==0.16.0
idna==3.20
importlib_metadata==8.9.0
itsdangerous==2.2.0
Jinja2==3.1.6
joblib==1.4.2
kiwisolver==1.5.1
Mako==1.4.3
Markdown==3.11.3
MarkupSafe==3.0.4
matplotlib==3.11.2
mlflow==2.22.0
mlflow-skinny==2.22.0
numpy==1.26.4
opentelemetry-api==1.45.2
opentelemetry-sdk==1.45.2
opentelemetry-semantic-conventions==0.66b2
packaging==24.2
pandas==2.1.4
pillow==13.0.0
protobuf==6.33.6
pyarrow==19.0.1
pyasn1==0.6.5
pyasn1_modules==0.4.2
pycparser==3.12
pydantic==2.14.3
pydantic_core==2.50.4
pyparsing==3.3.3
python-dateutil==2.9.0.post0
pytz==2026.6
PyYAML==6.0.3
requests==2.34.2
scikit-learn==1.5.2
scipy==1.14.1
six==1.17.0
smmap==5.0.3
SQLAlchemy==2.0.55
sqlparse==0.6.1
starlette==1.10.0
threadpoolctl==3.8.0
typing-inspection==0.4.5
typing_extensions==4.16.0
tzdata==2026.6
urllib3==2.8.0
uvicorn==0.54.0
Werkzeug==3.1.9
zipp==4.1.2
````

### `hw4/service/feature-service/Dockerfile`

- bytes: 368; sha256: `93fb28a2ec60d08254cb20f45b2563fed23f50c24d1b82ab714589929011157b`; оканчивается переводом строки

````dockerfile
FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY service/feature-service/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src /opt/hw4/src
ENV PYTHONPATH=/opt/hw4/src
WORKDIR /app
COPY service/feature-service/app.py /app/app.py
CMD ["python", "/app/app.py"]
````

### `hw4/service/feature-service/app.py`

- bytes: 1350; sha256: `374c2608c419dfc8841c9f6076d9c4e547ff133a5739030ba8bf36f25a52665d`; оканчивается переводом строки

````python
"""feature-service, 8081: выдача вектора из 8 признаков по client_id+as_of из Redis."""
from __future__ import annotations

import json
import sys

sys.path.insert(0, "/opt/hw4/src")

import redis  # noqa: E402

from hw4.common import FEATURE_NAMES, redis_client  # noqa: E402
from hw4.httpd import ApiError, serve  # noqa: E402

STORE = redis_client()


def get_features(query, _body):
    client_id = query.get("client_id")
    as_of = query.get("as_of")
    if not client_id or not as_of:
        raise ApiError(400, "invalid_request", "нужны параметры client_id и as_of")
    # as_of приходит как дата (YYYY-MM-DD); снимки в request.json — полночь.
    key = f"hw4:features:{client_id}:{as_of}T00:00:00"
    try:
        raw = STORE.get(key)
    except redis.exceptions.RedisError as error:
        raise ApiError(503, "features_unavailable", f"Redis недоступен: {error}") from error
    if raw is None:
        raise ApiError(404, "feature_not_found", f"нет ключа признаков на {as_of}")
    payload = json.loads(raw)
    features = {name: payload[name] for name in FEATURE_NAMES}
    return 200, {"client_id": client_id, "as_of": as_of, "features": features}


if __name__ == "__main__":
    serve({("GET", "/features"): get_features}, 8081)
````

### `hw4/service/feature-service/requirements.txt`

- bytes: 13; sha256: `0948e47ebb1d342e2545dc4025d7c82470d3c9a898147c2fe62bb3365537d6a6`; оканчивается переводом строки

````text
redis==5.2.1
````

### `hw4/service/gateway/Dockerfile`

- bytes: 352; sha256: `1fde1ea0379cca7958b3b97adb4499be37bf565ba6d694f2c5a0574d0509e7f6`; оканчивается переводом строки

````dockerfile
FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY service/gateway/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src /opt/hw4/src
ENV PYTHONPATH=/opt/hw4/src
WORKDIR /app
COPY service/gateway/app.py /app/app.py
CMD ["python", "/app/app.py"]
````

### `hw4/service/gateway/app.py`

- bytes: 11722; sha256: `4ac0efeeedb3a5b044981537cee658cbedacda203c2c7565f3c7b2a87353ffd1`; оканчивается переводом строки

````python
"""gateway, 8080: единственный публичный вход. /health, /predict, /predict/batch,
/model, /admin/activate — контракт TECHNICAL.md, разделы 8–9.

Отказы зависимостей переводятся в объявленные ошибки:
Redis/feature-service -> 503 features_unavailable,
MLflow/model-service -> 503 model_unavailable,
Postgres (состояние активной версии) -> 503 not_ready.
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import date

sys.path.insert(0, "/opt/hw4/src")

import psycopg2  # noqa: E402
import redis  # noqa: E402

from hw4.common import pg_connect, redis_client  # noqa: E402
from hw4.httpd import ApiError, error_body, serve  # noqa: E402

FEATURE_SERVICE = os.getenv("FEATURE_SERVICE_URL", "http://feature-service:8081")
MODEL_SERVICE = os.getenv("MODEL_SERVICE_URL", "http://model-service:8082")
ALLOWED_MODELS = {"hw4-logistic", "hw4-boosting"}
FEATURE_TIMEOUT = 5
MODEL_TIMEOUT = 20

STORE = redis_client()


def _http(method: str, url: str, payload: object | None = None, timeout: float = 5):
    request = urllib.request.Request(url, method=method)
    if payload is not None:
        request.data = json.dumps(payload).encode("utf-8")
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        raw = error.read().decode("utf-8", "replace")
        try:
            return error.code, json.loads(raw)
        except ValueError:
            return error.code, None
    except (OSError, ValueError):  # URLError, таймауты, обрыв соединения, битый JSON
        return None, None


def _error_code(body) -> str | None:
    if isinstance(body, dict) and isinstance(body.get("error"), dict):
        return body["error"].get("code")
    return None


def _active_model() -> dict | None:
    try:
        conn = pg_connect()
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"Postgres недоступен: {error}") from error
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "SELECT model_name, model_version, activation_id, state_id "
                "FROM hw4.active_model ORDER BY id DESC LIMIT 1"
            )
            row = cur.fetchone()
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"состояние активной версии недоступно: {error}") from error
    finally:
        conn.close()
    if row is None:
        return None
    return {"model_name": row[0], "model_version": row[1], "activation_id": row[2], "state_id": row[3]}


def _require_active() -> dict:
    active = _active_model()
    if active is None:
        raise ApiError(503, "not_ready", "активная версия ещё не выбрана")
    return active


def _valid_date(value: object) -> bool:
    if not isinstance(value, str) or len(value) != 10:
        return False
    try:
        date.fromisoformat(value)
        return True
    except ValueError:
        return False


def _client_exists(client_id: str) -> bool:
    pattern = f"hw4:features:{client_id}:*"
    try:
        for _ in STORE.scan_iter(match=pattern, count=500):
            return True
        return False
    except redis.exceptions.RedisError as error:
        raise ApiError(503, "features_unavailable", f"Redis недоступен: {error}") from error


def health(_query, _body):
    try:
        active = _active_model()
    except ApiError:
        active = None
    if active is None:
        return 503, {"status": "not_ready"}
    return 200, {"status": "ok", "model_name": active["model_name"], "model_version": active["model_version"]}


def model_info(_query, _body):
    return 200, _require_active()


def admin_activate(_query, body):
    if not isinstance(body, dict):
        raise ApiError(400, "invalid_request", "тело должно быть JSON-объектом")
    model_name = body.get("model_name")
    model_version = body.get("model_version")
    activation_id = body.get("activation_id")
    if (
        not isinstance(model_name, str)
        or not model_name
        or isinstance(model_version, bool)
        or not isinstance(model_version, (str, int))
        or str(model_version) == ""
        or not isinstance(activation_id, str)
        or not activation_id
    ):
        raise ApiError(400, "invalid_request", "нужны model_name, model_version, activation_id")
    model_version = str(model_version)

    try:
        conn = pg_connect()
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"Postgres недоступен: {error}") from error
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "SELECT model_name, model_version, state_id FROM hw4.active_model WHERE activation_id = %s",
                (activation_id,),
            )
            existing = cur.fetchone()
        if existing is not None:
            # Идемпотентность: повтор activation_id -> тот же state_id, без нового изменения.
            return 200, {
                "model_name": existing[0],
                "model_version": existing[1],
                "activation_id": activation_id,
                "state_id": existing[2],
            }

        if model_name not in ALLOWED_MODELS:
            raise ApiError(404, "model_not_found", f"модели {model_name} нет в MLflow")
        # Активируем только версию, которую model-service реально может загрузить.
        status, load_body = _http(
            "POST",
            f"{MODEL_SERVICE}/load",
            {"model_name": model_name, "model_version": model_version},
            timeout=MODEL_TIMEOUT,
        )
        if status is None:
            raise ApiError(503, "model_unavailable", "model-service недоступен")
        if status == 404:
            raise ApiError(404, "model_not_found", f"{model_name} v{model_version} нет в MLflow")
        if status != 200:
            raise ApiError(503, "model_unavailable", f"model-service: {_error_code(load_body) or status}")

        state_id = str(uuid.uuid4())
        with conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO hw4.active_model (model_name, model_version, activation_id, state_id) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (activation_id) DO NOTHING",
                (model_name, model_version, activation_id, state_id),
            )
            cur.execute("SELECT state_id FROM hw4.active_model WHERE activation_id = %s", (activation_id,))
            state_id = cur.fetchone()[0]
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"состояние активной версии недоступно: {error}") from error
    finally:
        conn.close()
    return 200, {
        "model_name": model_name,
        "model_version": model_version,
        "activation_id": activation_id,
        "state_id": state_id,
    }


def _predict_one(client_id: object, as_of: object, active: dict | None = None) -> dict:
    if not isinstance(client_id, str) or not client_id or not _valid_date(as_of):
        raise ApiError(400, "invalid_request", "нужны client_id (строка) и as_of (YYYY-MM-DD)")
    if not _client_exists(client_id):
        raise ApiError(404, "client_not_found", f"клиент {client_id} не найден в истории")

    query = urllib.parse.urlencode({"client_id": client_id, "as_of": as_of})
    status, body = _http("GET", f"{FEATURE_SERVICE}/features?{query}", timeout=FEATURE_TIMEOUT)
    if status is None:
        raise ApiError(503, "features_unavailable", "feature-service недоступен")
    if status == 404:
        raise ApiError(404, "feature_not_found", f"нет признаков на {as_of}")
    if status != 200 or not isinstance(body, dict) or not isinstance(body.get("features"), dict):
        raise ApiError(503, "features_unavailable", f"feature-service: {_error_code(body) or status}")
    features = body["features"]

    if active is None:
        active = _require_active()

    status, model_body = _http(
        "POST",
        f"{MODEL_SERVICE}/predict",
        {"model_name": active["model_name"], "model_version": active["model_version"], "features": features},
        timeout=MODEL_TIMEOUT,
    )
    if status is None:
        raise ApiError(503, "model_unavailable", "model-service недоступен")
    if status == 404:
        raise ApiError(404, "model_not_found", "модель или версия не найдена в MLflow")
    if status == 409:
        raise ApiError(409, "incompatible_model", "схема модели не совпадает с признаками")
    if status != 200 or not isinstance(model_body, dict) or "probability" not in model_body:
        raise ApiError(503, "model_unavailable", f"model-service: {_error_code(model_body) or status}")

    return {
        "client_id": client_id,
        "as_of": as_of,
        "probability": model_body["probability"],
        "model_name": active["model_name"],
        "model_version": active["model_version"],
        "feature_key": f"hw4:features:{client_id}:{as_of}",
    }


def predict(_query, body):
    if not isinstance(body, dict):
        raise ApiError(400, "invalid_request", "тело должно быть JSON-объектом")
    return 200, _predict_one(body.get("client_id"), body.get("as_of"))


def predict_batch(_query, body):
    if not isinstance(body, dict) or not isinstance(body.get("items"), list):
        raise ApiError(400, "invalid_request", "нужен список items")
    # Одна активная версия на весь пакет, даже если активация сменится посреди.
    active = _require_active()
    results = []
    for index, item in enumerate(body["items"]):
        client_id = item.get("client_id") if isinstance(item, dict) else None
        as_of = item.get("as_of") if isinstance(item, dict) else None
        try:
            prediction = _predict_one(client_id, as_of, active)
            # Поля прогноза лежат и на верхнем уровне элемента, и в "result":
            # контракт не фиксирует вложенность, читатель найдёт их в обоих местах.
            entry = {"index": index, "ok": True, **prediction, "result": prediction}
        except ApiError as error:
            # Ошибка элемента не роняет пакет: длина и порядок совпадают с запросом.
            entry = {"index": index, "ok": False, "client_id": client_id, "as_of": as_of, "status": error.status}
            entry.update(error_body(error.code, error.message))
        results.append(entry)
    return 200, {
        "model_name": active["model_name"],
        "model_version": active["model_version"],
        "results": results,
    }


if __name__ == "__main__":
    serve(
        {
            ("GET", "/health"): health,
            ("POST", "/predict"): predict,
            ("POST", "/predict/batch"): predict_batch,
            ("GET", "/model"): model_info,
            ("POST", "/admin/activate"): admin_activate,
        },
        8080,
    )
````

### `hw4/service/gateway/requirements.txt`

- bytes: 36; sha256: `8caf15f8ed671c07f02c981cb3878235c8d063cd526ec14f1d40cb9d81b72130`; оканчивается переводом строки

````text
redis==5.2.1
psycopg2-binary==2.9.9
````

### `hw4/service/model-service/Dockerfile`

- bytes: 364; sha256: `969f669e0f2196bc733bf021f36de5251048f60904dbfddb94282c7ec7dced4f`; оканчивается переводом строки

````dockerfile
FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
COPY service/model-service/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src /opt/hw4/src
ENV PYTHONPATH=/opt/hw4/src
WORKDIR /app
COPY service/model-service/app.py /app/app.py
CMD ["python", "/app/app.py"]
````

### `hw4/service/model-service/app.py`

- bytes: 5874; sha256: `7fd37a0a3371095c9d909f5ec12230f9207905efe7c9e151dc0ec78b840f5750`; оканчивается переводом строки

````python
"""model-service, 8082: применение модели (pipeline.joblib) из MLflow Model Registry.

POST /predict {"model_name","model_version","features"} -> {"probability"}
POST /load    {"model_name","model_version"}            -> {"loaded": true}  (прогрев/проверка при активации)

Ошибки: нет модели/версии -> 404 model_not_found; MLflow недоступен ->
503 model_unavailable (без многоминутных ретраев клиента MLflow).
"""
from __future__ import annotations

import os

# До импорта mlflow: без ретраев с бэкоффом и с коротким таймаутом, иначе при
# остановленном MLflow запрос висит минутами вместо быстрого 503.
os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "0")
os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "5")

import json  # noqa: E402
import sys  # noqa: E402
import tempfile  # noqa: E402
import threading  # noqa: E402
import time  # noqa: E402

sys.path.insert(0, "/opt/hw4/src")

import joblib  # noqa: E402
import mlflow  # noqa: E402
from mlflow.artifacts import download_artifacts  # noqa: E402
from mlflow.exceptions import MlflowException  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

from hw4.httpd import ApiError, serve  # noqa: E402

mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))

NOT_FOUND_CODES = {"RESOURCE_DOES_NOT_EXIST", "INVALID_PARAMETER_VALUE"}

_LOCK = threading.Lock()
_CACHE: dict[tuple[str, str], tuple] = {}
_VERIFIED: dict[tuple[str, str], float] = {}
VERIFY_TTL = 1.0


def _verify(model_name: str, model_version: str) -> None:
    """Версия должна существовать в MLflow прямо сейчас: MLflow — источник правды
    о моделях, поэтому при его отказе отвечаем 503 model_unavailable даже для уже
    загруженной модели. Успешная проверка кэшируется на VERIFY_TTL секунд."""
    key = (model_name, model_version)
    now = time.monotonic()
    if _VERIFIED.get(key, 0.0) > now:
        return
    try:
        MlflowClient().get_model_version(model_name, model_version)
    except MlflowException as error:
        if error.error_code in NOT_FOUND_CODES:
            raise ApiError(404, "model_not_found", f"{model_name} v{model_version} нет в MLflow") from error
        raise ApiError(503, "model_unavailable", f"MLflow недоступен: {error}") from error
    except Exception as error:  # noqa: BLE001 - сетевые ошибки клиента
        raise ApiError(503, "model_unavailable", f"MLflow недоступен: {error}") from error
    _VERIFIED[key] = now + VERIFY_TTL


def _load(model_name: str, model_version: str):
    key = (model_name, model_version)
    _verify(model_name, model_version)
    cached = _CACHE.get(key)
    if cached is not None:
        return cached
    with _LOCK:
        cached = _CACHE.get(key)
        if cached is not None:
            return cached
        try:
            local_dir = download_artifacts(
                artifact_uri=f"models:/{model_name}/{model_version}",
                dst_path=tempfile.mkdtemp(prefix="hw4-model-"),
            )
        except Exception as error:  # noqa: BLE001
            raise ApiError(503, "model_unavailable", f"не удалось скачать артефакты: {error}") from error
        pipeline_path = os.path.join(local_dir, "pipeline.joblib")
        schema_path = os.path.join(local_dir, "schema.json")
        if not os.path.isfile(pipeline_path) or not os.path.isfile(schema_path):
            raise ApiError(404, "model_not_found", f"{model_name} v{model_version}: нет артефактов")
        pipeline = joblib.load(pipeline_path)
        with open(schema_path, encoding="utf-8") as stream:
            schema = json.load(stream)
        entry = (pipeline, list(schema["features"]))
        _CACHE[key] = entry
        return entry


def _model_ref(body) -> tuple[str, str]:
    if not isinstance(body, dict):
        raise ApiError(400, "invalid_request", "тело должно быть JSON-объектом")
    model_name = body.get("model_name")
    model_version = body.get("model_version")
    if not isinstance(model_name, str) or not model_name:
        raise ApiError(400, "invalid_request", "нужен model_name")
    if isinstance(model_version, bool) or not isinstance(model_version, (str, int)) or str(model_version) == "":
        raise ApiError(400, "invalid_request", "нужен model_version")
    return model_name, str(model_version)


def load(_query, body):
    model_name, model_version = _model_ref(body)
    _load(model_name, model_version)
    return 200, {"model_name": model_name, "model_version": model_version, "loaded": True}


def predict(_query, body):
    model_name, model_version = _model_ref(body)
    features = body.get("features")
    if not isinstance(features, dict):
        raise ApiError(400, "invalid_request", "нужен объект features")
    pipeline, schema_features = _load(model_name, model_version)
    if set(schema_features) != set(features):
        raise ApiError(409, "incompatible_model", "признаки запроса не совпадают со schema.json модели")
    try:
        row = [[float(features[name]) for name in schema_features]]
    except (TypeError, ValueError) as error:
        raise ApiError(400, "invalid_request", f"нечисловой признак: {error}") from error
    probability = float(pipeline.predict_proba(row)[0][1])
    return 200, {"probability": probability}


if __name__ == "__main__":
    serve({("POST", "/predict"): predict, ("POST", "/load"): load}, 8082)
````

### `hw4/service/model-service/requirements.txt`

- bytes: 126; sha256: `f27463b685ad9318e6dc23d5ca641da87ffdc9db5a41ac30c0ee4b6f21b0dda8`; оканчивается переводом строки

````text
mlflow==2.22.0
scikit-learn==1.5.2
numpy==1.26.4
scipy==1.14.1
joblib==1.4.2
pandas==2.1.4
sqlalchemy==2.0.55
alembic==1.20.1
````

### `hw4/spark/Dockerfile`

- bytes: 849; sha256: `bc008c13e58f9f4007668fb4820fb95b7da08a27082c895a51ef74a5f9a5ceb0`; оканчивается переводом строки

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
RUN useradd --create-home --uid 1000 spark && mkdir -p /opt/spark-work && chown spark /opt/spark-work
USER spark
WORKDIR /home/spark
ENTRYPOINT ["tini", "--"]
````

### `hw4/spark/requirements.txt`

- bytes: 15; sha256: `ec4f4e1292e70f7ed372c54580bb940501ae76e546240f49205663cdb9b8e6fb`; оканчивается переводом строки

````text
pyspark==3.5.4
````

### `hw4/src/hw4/__init__.py`

- bytes: 0; sha256: `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`; БЕЗ перевода строки в конце

````python

````

### `hw4/src/hw4/common.py`

- bytes: 4121; sha256: `3e3bbb155681f28c464ac9ed5059dd66f4992fdc46a56ceda9d545ef1306dd0a`; оканчивается переводом строки

````python
"""Общие утилиты HW4: S3, Postgres, Redis, константы признаков."""
from __future__ import annotations

import os
import time

BUCKET = os.getenv("S3_BUCKET", "hw4")

FEATURE_NAMES = (
    "order_count_90d",
    "total_amount_90d",
    "average_order_amount_90d",
    "days_since_last_order",
    "distinct_stock_codes_90d",
    "return_rate_90d",
    "order_count_30d",
    "total_amount_30d",
)
INT_FEATURES = frozenset(
    {"order_count_90d", "days_since_last_order", "distinct_stock_codes_90d", "order_count_30d"}
)


def _close_after_put(params, **_):
    """SeaweedFS подвешивает соединение после PUT с пустым телом (например, маркеров).
    Закрываем соединение после каждого PutObject (тот же фикс, что в HW3)."""
    params["headers"]["Connection"] = "close"


def s3_client():
    import boto3
    from botocore.client import Config

    client = boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "local-hw4"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "local-hw4-only"),
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    client.meta.events.register("before-call.s3.PutObject", _close_after_put)
    return client


def ensure_bucket(client, bucket: str = BUCKET, attempts: int = 60) -> None:
    last = None
    for _ in range(attempts):
        try:
            names = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
            if bucket not in names:
                client.create_bucket(Bucket=bucket)
            return
        except Exception as error:  # noqa: BLE001 - S3 поднимается независимо
            last = error
            time.sleep(2)
    raise RuntimeError(f"S3 недоступен: {last!r}")


def pg_connect():
    import psycopg2

    return psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "airflow"),
        user=os.getenv("PG_USER", "airflow"),
        password=os.getenv("PG_PASSWORD", "airflow"),
    )


def ensure_schema(attempts: int = 60) -> None:
    """Создаёт схему/таблицу hw4.active_model; ждёт готовности Postgres."""
    last = None
    for _ in range(attempts):
        try:
            conn = pg_connect()
            try:
                with conn, conn.cursor() as cur:
                    cur.execute("CREATE SCHEMA IF NOT EXISTS hw4")
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS hw4.active_model (
                            id BIGSERIAL PRIMARY KEY,
                            model_name TEXT NOT NULL,
                            model_version TEXT NOT NULL,
                            activation_id TEXT NOT NULL UNIQUE,
                            state_id TEXT NOT NULL,
                            activated_at TIMESTAMPTZ NOT NULL DEFAULT now()
                        )
                        """
                    )
                return
            finally:
                conn.close()
        except Exception as error:  # noqa: BLE001
            last = error
            time.sleep(2)
    raise RuntimeError(f"Postgres недоступен: {last!r}")


def redis_client():
    import redis

    return redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
        # Короткие таймауты: при остановленном Redis сервис должен быстро
        # ответить 503 features_unavailable, а не висеть.
        socket_connect_timeout=2,
        socket_timeout=2,
    )
````

### `hw4/src/hw4/httpd.py`

- bytes: 2885; sha256: `b88ba47989fe3d106ed0c6fcfb119a6891d7aabaed96321f42e47c0ac6ede148`; оканчивается переводом строки

````python
"""Минимальный JSON HTTP-сервер на stdlib — без сторонних веб-зависимостей."""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str):
        self.status = status
        self.code = code
        self.message = message
        super().__init__(f"{status} {code}: {message}")


def error_body(code: str, message: str) -> dict:
    return {"error": {"code": code, "message": message}}


def make_handler(routes: dict):
    """routes: {(method, path): callable(query: dict, body) -> (status, dict)}"""

    class Handler(BaseHTTPRequestHandler):
        server_version = "hw4-service/1.0"

        def _dispatch(self, method: str) -> None:
            parsed = urlparse(self.path)
            query = {key: value[0] for key, value in parse_qs(parsed.query).items()}
            body = None
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                raw = self.rfile.read(length)
                try:
                    body = json.loads(raw.decode("utf-8"))
                except ValueError:
                    self._write(400, error_body("invalid_request", "тело запроса не JSON"))
                    return
            handler = routes.get((method, parsed.path))
            if handler is None:
                self._write(404, error_body("not_found", "нет такого маршрута"))
                return
            try:
                status, payload = handler(query, body)
            except ApiError as error:
                self._write(error.status, error_body(error.code, error.message))
                return
            except Exception as error:  # noqa: BLE001 - не роняем сервис на отказе обработчика
                self._write(500, error_body("internal_error", str(error)))
                return
            self._write(status, payload)

        def _write(self, status: int, payload: dict) -> None:
            data = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):  # noqa: N802
            self._dispatch("GET")

        def do_POST(self):  # noqa: N802
            self._dispatch("POST")

        def log_message(self, format, *args):  # noqa: A002
            pass

    return Handler


def serve(routes: dict, port: int) -> None:
    server = ThreadingHTTPServer(("0.0.0.0", port), make_handler(routes))
    server.serve_forever()
````

### `hw4/src/hw4/temporal.py`

- bytes: 4887; sha256: `5976124e7687add0d2a6bae081ec4a97579955c27f8ee890d715b9cb4194e5c2`; оканчивается переводом строки

````python
"""Расчёт восьми признаков HW4 на пару (client_id, as_of) — pandas-реализация.

Покупка: строка с quantity>0 и unit_price>0. Отмена: invoice_id начинается на 'C'
(без учёта регистра). Популяция снимка — клиенты с хотя бы одним событием
(покупка или отмена) строго до as_of. days_since_last_order считается по всей
истории до as_of (без ограничения окном); остальные признаки — в окнах
90/30 дней [as_of-N, as_of).
"""
from __future__ import annotations

import gzip
from datetime import datetime, timedelta
from decimal import ROUND_HALF_EVEN, Decimal

import pandas as pd

TS_FORMAT = "%Y-%m-%dT%H:%M:%S"


def load_history(path) -> pd.DataFrame:
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        frame = pd.read_csv(stream, dtype={"invoice_id": str, "stock_code": str, "customer_id": str})
    frame["invoice_at"] = pd.to_datetime(frame["invoice_at"], format=TS_FORMAT)
    frame["quantity"] = frame["quantity"].astype(int)
    frame["unit_price"] = frame["unit_price"].astype(float)
    frame = frame[frame["customer_id"].notna() & (frame["customer_id"].astype(str).str.len() > 0)]
    frame["is_cancel"] = frame["invoice_id"].astype(str).str.upper().str.startswith("C")
    # Покупка и отмена — взаимоисключающие категории: строка отмены с
    # quantity>0/unit_price>0 (как в игрушечной фикстуре) не должна также
    # считаться покупкой.
    frame["is_purchase"] = (frame["quantity"] > 0) & (frame["unit_price"] > 0) & ~frame["is_cancel"]
    frame["amount"] = frame["quantity"] * frame["unit_price"]
    return frame


def _round2(value: float) -> str:
    return str(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN))


def _round6(value: float) -> str:
    return str(Decimal(str(value)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN))


def features_for_snapshot(
    history: pd.DataFrame, as_of: datetime, history_days: int = 90, short_days: int = 30
) -> dict[str, dict]:
    """Возвращает {client_id: {feature_name: value}} для всех клиентов с событием до as_of."""
    before = history[history["invoice_at"] < as_of]
    population = before["customer_id"].unique()

    win90 = history[(history["invoice_at"] >= as_of - timedelta(days=history_days)) & (history["invoice_at"] < as_of)]
    win30 = history[(history["invoice_at"] >= as_of - timedelta(days=short_days)) & (history["invoice_at"] < as_of)]

    purch90 = win90[win90["is_purchase"]]
    cancel90 = win90[win90["is_cancel"]]
    purch30 = win30[win30["is_purchase"]]
    last_purchase = before[before["is_purchase"]].groupby("customer_id")["invoice_at"].max()

    order_count_90 = purch90.groupby("customer_id").size()
    total_90 = purch90.groupby("customer_id")["amount"].sum()
    distinct_90 = purch90.groupby("customer_id")["stock_code"].nunique()
    cancel_count_90 = cancel90.groupby("customer_id").size()
    order_count_30 = purch30.groupby("customer_id").size()
    total_30 = purch30.groupby("customer_id")["amount"].sum()

    as_of_date = as_of.date()
    result: dict[str, dict] = {}
    for client in population:
        oc90 = int(order_count_90.get(client, 0))
        t90 = float(total_90.get(client, 0.0))
        d90 = int(distinct_90.get(client, 0))
        c90 = int(cancel_count_90.get(client, 0))
        oc30 = int(order_count_30.get(client, 0))
        t30 = float(total_30.get(client, 0.0))
        avg90 = 0.0 if oc90 == 0 else t90 / oc90
        denom = oc90 + c90
        rr90 = 0.0 if denom == 0 else c90 / denom
        last = last_purchase.get(client)
        days_since = -1 if last is None or pd.isna(last) else (as_of_date - last.date()).days
        result[str(client)] = {
            "order_count_90d": oc90,
            "total_amount_90d": _round6(t90),
            "average_order_amount_90d": _round2(avg90),
            "days_since_last_order": int(days_since),
            "distinct_stock_codes_90d": d90,
            "return_rate_90d": _round6(rr90),
            "order_count_30d": oc30,
            "total_amount_30d": _round6(t30),
        }
    return result


def label_for_snapshot(history: pd.DataFrame, as_of: datetime, horizon_days: int = 30) -> set[str]:
    """Клиенты, совершившие покупку в [as_of, as_of+horizon_days) — цель для обучения."""
    until = as_of + timedelta(days=horizon_days)
    future = history[
        (history["invoice_at"] >= as_of) & (history["invoice_at"] < until) & history["is_purchase"]
    ]
    return {str(client) for client in future["customer_id"].unique()}
````

### `hw4/src/hw4/train.py`

- bytes: 5663; sha256: `71818891f49657f9ea06da3d9cf1610ce0197a470044aa5008496cda47c95e68`; оканчивается переводом строки

````python
"""Обучение и регистрация hw4-logistic / hw4-boosting в MLflow.

Признаки и целевая переменная не фиксированы контрактом (раздел "внутренняя
структура модулей — на ваше усмотрение") — здесь используется репейт-покупка
в ближайшие HORIZON_DAYS дней после снимка, как в HW3, но на новых восьми
признаках HW4. Это осознанное упрощение: check.py не проверяет качество
модели, только форму сервиса (вероятность в [0,1], согласованность версии,
артефакты pipeline.joblib/schema.json/manifest.json).
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import joblib
import mlflow
import numpy as np
from mlflow.tracking import MlflowClient
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from hw4.common import FEATURE_NAMES
from hw4.temporal import TS_FORMAT, features_for_snapshot, label_for_snapshot, load_history

SEED = 2026
HISTORY_DAYS = 90
HORIZON_DAYS = 30
INPUT_DIR = Path(os.getenv("HW4_INPUT_ROOT", "/input"))


def _build_dataset() -> tuple[np.ndarray, np.ndarray]:
    request = json.loads((INPUT_DIR / "request.json").read_text(encoding="utf-8"))
    history = load_history(INPUT_DIR / request["input_path"])
    observed_from = datetime.strptime(request["observed_from"], TS_FORMAT)
    observed_until = datetime.strptime(request["observed_until"], TS_FORMAT)

    cutoffs: list[datetime] = []
    cursor = observed_from + timedelta(days=min(HISTORY_DAYS, 60))
    end = observed_until - timedelta(days=HORIZON_DAYS)
    step = timedelta(days=14)
    while cursor <= end:
        cutoffs.append(cursor)
        cursor += step
    if not cutoffs:
        # Слишком короткая история (игрушечные данные) — берём единственную
        # допустимую точку, пусть даже признаки будут почти без истории.
        cutoffs = [max(observed_from, end)]

    rows: list[list[float]] = []
    labels: list[int] = []
    for as_of in cutoffs:
        features = features_for_snapshot(history, as_of, history_days=HISTORY_DAYS)
        positives = label_for_snapshot(history, as_of, horizon_days=HORIZON_DAYS)
        for client_id, values in features.items():
            rows.append([float(values[name]) for name in FEATURE_NAMES])
            labels.append(1 if client_id in positives else 0)

    if not rows:
        rows = [[0.0] * len(FEATURE_NAMES)]
        labels = [0]
    return np.array(rows, dtype=float), np.array(labels, dtype=int)


def _pipeline(kind: str) -> Pipeline:
    if kind == "logistic":
        model = LogisticRegression(C=1.0, max_iter=1000, random_state=SEED)
    else:
        model = GradientBoostingClassifier(random_state=SEED)
    return Pipeline([("scaler", StandardScaler()), ("model", model)])


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def train_and_register(model_name: str, kind: str) -> str:
    """Обучает пайплайн, логирует артефакты в MLflow и регистрирует версию модели."""
    features, labels = _build_dataset()
    if len(np.unique(labels)) < 2:
        # Вырожденный случай (игрушечные данные / один класс) — константный
        # предиктор вместо отказа всего пайплайна.
        pipeline = Pipeline([("model", DummyClassifier(strategy="prior", random_state=SEED))])
    else:
        pipeline = _pipeline(kind)
    pipeline.fit(features, labels)

    client = MlflowClient()
    experiment = mlflow.set_experiment("hw4-serving")
    with mlflow.start_run(experiment_id=experiment.experiment_id, run_name=model_name) as run:
        mlflow.log_param("kind", kind)
        mlflow.log_param("n_train", int(len(labels)))
        mlflow.log_param("n_positive", int(labels.sum()))
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            joblib.dump(pipeline, tmp_path / "pipeline.joblib")
            (tmp_path / "schema.json").write_text(
                json.dumps({"features": list(FEATURE_NAMES)}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            manifest = {
                "files": {name: _hash(tmp_path / name) for name in ("pipeline.joblib", "schema.json")}
            }
            (tmp_path / "manifest.json").write_text(
                json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            for name in ("pipeline.joblib", "schema.json", "manifest.json"):
                mlflow.log_artifact(str(tmp_path / name))
        run_id = run.info.run_id

    try:
        client.create_registered_model(model_name)
    except Exception:  # noqa: BLE001 - модель уже зарегистрирована
        pass
    version = client.create_model_version(name=model_name, source=f"runs:/{run_id}/", run_id=run_id)
    return version.version
````
