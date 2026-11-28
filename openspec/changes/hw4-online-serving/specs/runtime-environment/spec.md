# runtime-environment

## ADDED Requirements

### Requirement: Состав сервисов compose
Проект SHALL поднимать одним `docker compose up` из `hw4/compose.yaml` ровно эти обязательные сервисы: `postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`, `seaweedfs`, `mlflow`, `redis`, `gateway`, `feature-service`, `model-service`, `feature-build`, `feature-loader`; имя проекта compose — `hw4`.

#### Scenario: Конфигурация содержит все сервисы
- **WHEN** выполняется `docker compose -f hw4/compose.yaml config`
- **THEN** в выводе присутствуют все 14 перечисленных сервисов

### Requirement: Публикация портов
Только сервис `gateway` SHALL публиковать порт на хост — `8080:8080`; остальные сервисы MUST NOT иметь раздела `ports`.

#### Scenario: Наружу открыт только gateway
- **WHEN** проверяется раздел `ports` каждого сервиса
- **THEN** он есть только у `gateway` и равен `"8080:8080"`

### Requirement: Одноразовые сервисы и порядок запуска
`feature-build` и `feature-loader` SHALL завершаться с кодом 0 и MUST NOT иметь политики `restart` `always`, `on-failure` или `unless-stopped`. `feature-loader` SHALL зависеть от `feature-build` с `condition: service_completed_successfully`; `gateway` SHALL зависеть от `feature-build` и `feature-loader` с тем же условием, а также от `feature-service`, `model-service` (`service_started`) и `postgres` (`service_healthy`). `airflow-webserver` и `airflow-scheduler` SHALL зависеть от `airflow-init` с `condition: service_completed_successfully`.

#### Scenario: gateway стартует после офлайн-пути
- **WHEN** `feature-build` и `feature-loader` завершились с кодом 0
- **THEN** compose запускает `gateway`

### Requirement: Вход только для чтения
Вход SHALL монтироваться как `${HW4_INPUT_DIR:-./data}:/input:ro` в `feature-build` и во все сервисы Airflow; другие монтирования исходников MUST NOT использоваться.

#### Scenario: Вход read-only
- **WHEN** рендерится конфигурация с `HW4_INPUT_DIR`
- **THEN** у `feature-build` есть монтирование с целью `/input` и `read_only: true`

### Requirement: Запрет runtime-монтирований в /opt
Никакой сервис MUST NOT иметь bind или volume с целью `/opt` или внутри `/opt`. Код `src/hw4` и DAG-и SHALL копироваться в образы на этапе сборки (`COPY src /opt/hw4/src`, `COPY airflow/dags /opt/airflow/dags`) с контекстом сборки `.` (каталог `hw4/`) и `dockerfile: <сервис>/Dockerfile`.

#### Scenario: Валидатор контракта принимает монтирования
- **WHEN** запускается `sh check.sh HW4 --preflight-only`
- **THEN** проверка C1 проходит без `compose_sensitive_mount`

### Requirement: Образы и версии
Сторонние образы SHALL быть закреплены digest: `postgres:16.6-bookworm@sha256:557fea37a744d5f4c8faab304b0a90858b53ab119735a88c131fd19dab802f36`, `redis:7.4.2-alpine@sha256:02419de7eddf55aa5bcf49efb74e88fa8d931b4d77c07eff8a6b2144472b6952`, `chrislusf/seaweedfs:4.48@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d`, базовые `apache/airflow:2.10.5-python3.12@sha256:6499a680a93463846d3a6be980e85d601dc97b0d81e82eed9ef5e5cb9da31b79` и `python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3`. Пакеты инференса SHALL совпадать с `hw4/versions.json`: mlflow 2.22.0, scikit-learn 1.5.2, numpy 1.26.4, scipy 1.14.1, pandas 2.1.4, pyarrow 19.0.0, joblib 1.4.2, boto3 1.36.3, redis 5.2.1, psycopg2-binary 2.9.9.

#### Scenario: Сборка воспроизводима
- **WHEN** выполняется `docker compose build`
- **THEN** все образы собираются из закреплённых базовых образов и версий

### Requirement: Сборка образа Airflow
Образ Airflow SHALL устанавливать зависимости командой `pip install` от пользователя `airflow` (не root) с `--constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt`; `hw4/airflow/requirements.txt` MUST NOT фиксировать `sqlalchemy`, `alembic` и версию `psycopg2-binary` (их определяют Airflow и его constraints).

#### Scenario: Образ Airflow собирается
- **WHEN** собирается `airflow-init`
- **THEN** установка зависимостей завершается без ResolutionImpossible

### Requirement: Healthchecks инфраструктуры
SeaweedFS SHALL проверяться командой `wget -S -O /dev/null http://127.0.0.1:8333/ 2>&1 | grep -q 'HTTP/'` (адрес 127.0.0.1, не localhost); MLflow — GET `http://127.0.0.1:5000/health`; Postgres — `pg_isready -U airflow -d airflow`; Redis — `redis-cli ping`. Spark master и worker SHALL задавать память через `SPARK_DAEMON_MEMORY: 512m`, а не `-Xmx` в `SPARK_*_OPTS`.

#### Scenario: Стек становится healthy
- **WHEN** выполняется `docker compose up --wait`
- **THEN** все сервисы с healthcheck переходят в healthy

### Requirement: Хранилище S3 и MLflow
MLflow SHALL запускаться с `--backend-store-uri sqlite:////mlflow-data/mlflow.db`, `--artifacts-destination s3://hw4/mlflow-artifacts` и `--serve-artifacts`; образ MLflow SHALL фиксировать `sqlalchemy==2.0.55` и `alembic==1.20.1`. Клиент boto3 SHALL использовать path-style адресацию, `request_checksum_calculation="when_required"`, `response_checksum_validation="when_required"` и заголовок `Connection: close` для каждого `PutObject` (обход зависания SeaweedFS).

#### Scenario: Артефакты пишутся в SeaweedFS
- **WHEN** клиент логирует артефакт в MLflow
- **THEN** сервер MLflow сохраняет его в бакет `hw4` через прокси артефактов
