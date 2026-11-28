#!/usr/bin/env python3
"""Генератор OpenSpec-пакетов MLSD HW4/HW5 из рабочего дерева репозитория.

Запуск из корня репозитория:
    python3 make_openspec.py hw4      # -> openspec/changes/hw4-online-serving/
    python3 make_openspec.py hw5      # -> openspec/changes/hw5-transaction-stream/

proposal.md, tasks.md и specs/*/spec.md — тексты требований (ниже в файле).
design.md собирается из ВАШИХ файлов hw4/ или hw5/: каждый файл решения
встраивается целиком с SHA-256 и размером, чтобы генератор по спеке
воспроизвёл зачтённую реализацию байт в байт.
"""
from __future__ import annotations

import base64
import hashlib
import re
import sys
from pathlib import Path

# --------------------------------------------------------------------- общие части

FENCE_LANG = {
    ".py": "python",
    ".yaml": "yaml",
    ".yml": "yaml",
    ".json": "json",
    ".md": "markdown",
    ".txt": "text",
    ".lock": "text",
}

SKIP_PARTS = {"__pycache__", ".pytest_cache", "output", "runtime", "state", ".venv"}


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fence_for(text: str) -> str:
    longest = max((len(m.group(0)) for m in re.finditer(r"`{3,}", text)), default=0)
    return "`" * max(4, longest + 1)


def lang_for(path: Path) -> str:
    if path.name == "Dockerfile":
        return "dockerfile"
    return FENCE_LANG.get(path.suffix, "text")


def collect(project: Path, include, exclude) -> list[Path]:
    files = []
    for path in sorted(project.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(project)
        if any(part in SKIP_PARTS for part in rel.parts):
            continue
        rel_s = rel.as_posix()
        if any(rel_s == e or rel_s.startswith(e.rstrip("/") + "/") for e in exclude):
            continue
        if any(rel_s == i or rel_s.startswith(i.rstrip("/") + "/") or Path(rel_s).match(i) for i in include):
            files.append(path)
    return files


def embed_text(project_name: str, project: Path, path: Path) -> str:
    data = path.read_bytes()
    text = data.decode("utf-8")
    rel = f"{project_name}/{path.relative_to(project).as_posix()}"
    fence = fence_for(text)
    body = text if text.endswith("\n") else text + "\n"
    trailing = "оканчивается переводом строки" if text.endswith("\n") else "БЕЗ перевода строки в конце"
    return (
        f"### `{rel}`\n\n"
        f"- bytes: {len(data)}; sha256: `{sha256(data)}`; {trailing}\n\n"
        f"{fence}{lang_for(path)}\n{body}{fence}\n"
    )


def embed_binary(project_name: str, project: Path, path: Path) -> str:
    data = path.read_bytes()
    rel = f"{project_name}/{path.relative_to(project).as_posix()}"
    encoded = base64.b64encode(data).decode("ascii")
    lines = "\n".join(encoded[i:i + 76] for i in range(0, len(encoded), 76))
    return (
        f"### `{rel}` (бинарный, base64)\n\n"
        f"- bytes: {len(data)}; sha256: `{sha256(data)}`\n"
        f"- восстановление, если файла нет: сохранить блок в `{rel}.b64`, затем "
        f"`python3 -c \"import base64,sys;open('{rel}','wb').write(base64.b64decode(open('{rel}.b64').read()))\"` "
        f"и удалить `.b64`.\n\n````base64\n{lines}\n````\n"
    )


def build_design(cfg: dict, repo: Path) -> str:
    project = repo / cfg["project"]
    texts = collect(project, cfg["embed"], cfg["exclude"])
    binaries = collect(project, cfg.get("embed_binary", []), []) if cfg.get("embed_binary") else []
    texts = [p for p in texts if p not in binaries]
    missing = [i for i in cfg["required"] if not (project / i).exists()]
    if missing:
        raise SystemExit(f"нет обязательных файлов: {missing}")
    manifest_rows = "\n".join(
        f"| `{cfg['project']}/{p.relative_to(project).as_posix()}` | {p.stat().st_size} | `{sha256(p.read_bytes())[:16]}…` |"
        for p in texts + binaries
    )
    parts = [
        cfg["design_intro"],
        "## Перечень файлов эталонной реализации\n\n"
        "| Файл | bytes | sha256 (префикс) |\n|---|---:|---|\n" + manifest_rows + "\n",
        cfg["design_decisions"],
        "## Эталонная реализация (содержимое файлов)\n\n"
        "Каждый блок ниже — полное содержимое файла. Создайте файл по указанному пути с "
        "ровно этим содержимым (UTF-8, без изменений форматирования) и сверьте sha256.\n",
    ]
    parts += [embed_text(cfg["project"], project, p) for p in texts]
    parts += [embed_binary(cfg["project"], project, p) for p in binaries]
    return "\n".join(parts)


def write_package(cfg: dict, repo: Path) -> Path:
    target = repo / "openspec" / "changes" / cfg["change"]
    if target.exists():
        raise SystemExit(f"{target} уже существует — удалите его или перенесите в archive/")
    (target / "specs").mkdir(parents=True)
    (target / "proposal.md").write_text(cfg["proposal"], encoding="utf-8")
    (target / "tasks.md").write_text(cfg["tasks"], encoding="utf-8")
    (target / "design.md").write_text(build_design(cfg, repo), encoding="utf-8")
    for capability, text in cfg["specs"].items():
        (target / "specs" / capability).mkdir(parents=True)
        (target / "specs" / capability / "spec.md").write_text(text, encoding="utf-8")
    return target


# ===================================================================== HW4

HW4_PROPOSAL = """# HW4: онлайн-хранилище признаков и сервис применения модели

## Why

Модель повторной покупки из HW3 должна применяться как сервис: по паре
«клиент + дата» брать восемь признаков из онлайн-хранилища и отвечать
вероятностью выбранной версии модели. Нужны офлайн-сборка признаков,
загрузка в Redis, три HTTP-сервиса, две версии модели в MLflow и
идемпотентное переключение активной версии, переживающее перезапуск.

## What Changes

- Каталог `hw4/` с `compose.yaml` из 14 обязательных сервисов; наружу
  публикуется только `gateway:8080`.
- Офлайн-путь: `feature-build` считает 8 признаков снимков `request.json`
  в `offline/features/features.parquet` (SeaweedFS, бакет `hw4`),
  `feature-loader` пишет ключи `hw4:features:<client_id>:<as_of>` в Redis.
- Обучение и регистрация моделей `hw4-logistic` и `hw4-boosting` в MLflow
  (DAG `hw4_training`, `schedule="@once"`) и начальная активная версия.
- Сервисы `gateway` (8080), `feature-service` (8081), `model-service` (8082)
  с единым форматом ошибок и объявленными кодами отказов.
- Таблица `hw4.active_model` в Postgres; `POST /admin/activate`
  идемпотентен по `activation_id`.
- Полная эталонная реализация — в `design.md` (каждый файл целиком).

## Capabilities

### New Capabilities

- `runtime-environment`: состав и правила `compose.yaml`, образы, сборка, healthchecks.
- `offline-features`: восемь признаков, Parquet и ключи Redis.
- `model-registry`: обучение, артефакты и регистрация двух моделей в MLflow.
- `serving-api`: эндпоинты gateway/feature-service/model-service, ошибки, активная версия.

## Impact

Новый каталог `hw4/` и `openspec/changes/hw4-online-serving/`. Пакет HW3
переносится в `openspec/changes/archive/`. Файлы курса (`hw4/check.py`,
`hw4/checks/`, `hw4/data/`, `hw4/tests/`, `hw4/versions.json`,
`hw4/TECHNICAL.md`, `hw4/.gitignore`) не изменяются.

## Non-goals

- Подбор и улучшение качества модели: целевая переменная и обучение — минимально
  достаточные для двух рабочих версий.
- Распределённый Spark в пути признаков: расчёт на pandas/scikit-learn,
  кластер Spark присутствует структурно.
"""

HW4_TASKS = """# Задачи HW4

Каждый файл создаётся точно по `design.md` (раздел «Эталонная реализация»):
содержимое байт в байт, сверка sha256 по перечню файлов.

## 1. Окружение

- [ ] 1.1 Создать `hw4/compose.yaml` по design.md (14 сервисов, только `gateway` публикует `8080:8080`).
- [ ] 1.2 Создать `hw4/airflow/Dockerfile` и `hw4/airflow/requirements.txt` (pip от пользователя airflow, constraints Airflow 2.10.5).
- [ ] 1.3 Создать `hw4/spark/Dockerfile`, `hw4/spark/requirements.txt`, `hw4/mlflow/Dockerfile`, `hw4/mlflow/requirements.txt`.
- [ ] 1.4 Создать `hw4/requirements.lock`.

## 2. Общий пакет

- [ ] 2.1 Создать `hw4/src/hw4/__init__.py`, `common.py`, `httpd.py`, `temporal.py`, `train.py` по design.md.

## 3. Офлайн-признаки

- [ ] 3.1 Создать `hw4/offline/feature-build/{Dockerfile,requirements.txt,run.py}`.
- [ ] 3.2 Создать `hw4/offline/feature-loader/{Dockerfile,requirements.txt,run.py}`.

## 4. Модели

- [ ] 4.1 Создать `hw4/airflow/dags/hw4_training.py` и `hw4/config/models.json`.

## 5. Сервисы

- [ ] 5.1 Создать `hw4/service/feature-service/{Dockerfile,requirements.txt,app.py}`.
- [ ] 5.2 Создать `hw4/service/model-service/{Dockerfile,requirements.txt,app.py}`.
- [ ] 5.3 Создать `hw4/service/gateway/{Dockerfile,requirements.txt,app.py}`.

## 6. Документация и проверка

- [ ] 6.1 Создать `hw4/README.md`.
- [ ] 6.2 Сверить sha256 всех созданных файлов с перечнем в design.md.
- [ ] 6.3 Выполнить `sh check.sh HW4 --preflight-only`, затем `sh check.sh HW4` — все пункты PASS.
"""

HW4_SPEC_RUNTIME = """# runtime-environment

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
"""

HW4_SPEC_FEATURES = """# offline-features

## ADDED Requirements

### Requirement: Классификация строк
Строка SHALL считаться отменой, если `invoice_id` начинается с `C` без учёта регистра; покупкой — если она не отмена и `quantity > 0` и `unit_price > 0`. Строки с пустым `customer_id` SHALL исключаться.

#### Scenario: Отмена с положительными значениями не покупка
- **WHEN** строка `invoice_id=C1` имеет `quantity=1` и `unit_price=10`
- **THEN** она учитывается как отмена и не учитывается как покупка

### Requirement: Восемь признаков
Для пары `client_id` + `as_of` система SHALL вычислять, с окнами `[as_of-90д, as_of)` и `[as_of-30д, as_of)`: `order_count_90d` (число строк-покупок), `total_amount_90d` (сумма `quantity*unit_price`, 6 знаков), `average_order_amount_90d` (`total/count`, half-even, 2 знака, `0.00` при нуле), `days_since_last_order` (календарные дни от последней покупки до `as_of` по всей истории, `-1` если покупок нет), `distinct_stock_codes_90d`, `return_rate_90d` (отмены/(покупки+отмены), half-even, 6 знаков, `0` при нулевом знаменателе), `order_count_30d`, `total_amount_30d`.

#### Scenario: Эталон фикстуры
- **WHEN** считаются признаки клиента `A` на `2011-03-01T00:00:00` по `hw4/data/history.csv.gz`
- **THEN** результат совпадает с `hw4/data/expected_features.json`: `order_count_90d=3`, `total_amount_90d=55.000000`, `average_order_amount_90d=18.33`, `days_since_last_order=9`, `return_rate_90d=0.250000`

### Requirement: Популяция снимка
В снимок SHALL входить каждый клиент, у которого есть хотя бы одна строка строго до `as_of`.

#### Scenario: Клиент без строк до даты
- **WHEN** у клиента все строки не раньше `as_of`
- **THEN** строки этого клиента для данного `as_of` нет

### Requirement: Parquet признаков
`feature-build` SHALL читать `/input/request.json` и `/input/<input_path>`, считать признаки для каждого `snapshots[].as_of` и записывать один файл `offline/features/features.parquet` в бакет `hw4` SeaweedFS со схемой: `client_id` string, `as_of` string (как в request.json), `order_count_90d`/`days_since_last_order`/`distinct_stock_codes_90d`/`order_count_30d` int64, `total_amount_90d` и `total_amount_30d` decimal128(20,6), `average_order_amount_90d` decimal128(20,2), `return_rate_90d` decimal128(10,6). Процесс SHALL завершаться через `os._exit(main())`.

#### Scenario: Типы колонок
- **WHEN** проверка читает Parquet
- **THEN** денежные колонки имеют тип decimal, а не string

### Requirement: Ключи Redis
`feature-loader` SHALL для каждой строки Parquet записывать ключ `hw4:features:<client_id>:<as_of>`, где `as_of` — полная строка из Parquet (например `2011-03-01T00:00:00`), со значением JSON `{"client_id", "as_of", <8 признаков>}`; decimal-значения — строки с полной шкалой (`"55.000000"`), целые — числа.

#### Scenario: Ключ фикстуры
- **WHEN** загрузка завершена
- **THEN** `GET hw4:features:A:2011-03-01T00:00:00` возвращает JSON с `"client_id": "A"` и восемью признаками
"""

HW4_SPEC_MODELS = """# model-registry

## ADDED Requirements

### Requirement: Обучение по расписанию @once
DAG `hw4_training` SHALL иметь `schedule="@once"`, `catchup=False`, `max_active_runs=1` и задачи `init_schema >> [train_logistic, train_boosting] >> activate_default`; ручной `airflow dags trigger` в `airflow-init` MUST NOT использоваться (DAG ещё не в базе метаданных).

#### Scenario: Обучение запускается само
- **WHEN** поднимается `airflow-scheduler`
- **THEN** DAG `hw4_training` выполняется ровно один раз без ручного запуска

### Requirement: Две модели в MLflow
Система SHALL регистрировать в MLflow Model Registry ровно две модели: `hw4-logistic` (StandardScaler + LogisticRegression(C=1.0, max_iter=1000, random_state=2026)) и `hw4-boosting` (StandardScaler + GradientBoostingClassifier(random_state=2026)); при одноклассовой выборке — DummyClassifier(strategy="prior", random_state=2026). Целевая переменная — покупка клиента в `[as_of, as_of+30д)`, точки отсечения каждые 14 дней внутри периода наблюдения.

#### Scenario: Версии зарегистрированы
- **WHEN** DAG завершился
- **THEN** у `hw4-logistic` и `hw4-boosting` есть версия `1` в MLflow

### Requirement: Артефакты версии
Каждая версия SHALL содержать артефакты `pipeline.joblib`, `schema.json` (`{"features": [8 признаков в порядке применения]}`) и `manifest.json` (`{"files": {имя: sha256}}`), а источник версии — `runs:/<run_id>/`.

#### Scenario: Загрузка по паре имя+версия
- **WHEN** model-service скачивает `models:/hw4-logistic/1`
- **THEN** в каталоге есть `pipeline.joblib` и `schema.json`

### Requirement: Начальная активная версия
Задача `activate_default` SHALL, если `hw4.active_model` пуста, вставить строку (`hw4-logistic`, последняя версия, `activation_id='startup'`, `state_id='startup-0001'`) с `ON CONFLICT (activation_id) DO NOTHING`.

#### Scenario: Health после обучения
- **WHEN** DAG завершился на чистой среде
- **THEN** `GET /health` возвращает `200` с `model_name=hw4-logistic`, `model_version=1`
"""

HW4_SPEC_SERVING = """# serving-api

## ADDED Requirements

### Requirement: Единый формат ошибок
Все сервисы SHALL отвечать на ошибки телом `{"error": {"code": "...", "message": "..."}}` с кодами и статусами: `invalid_request` 400, `client_not_found` 404, `feature_not_found` 404, `model_not_found` 404, `incompatible_model` 409, `features_unavailable` 503, `model_unavailable` 503, `not_ready` 503. HTTP-сервер SHALL быть на stdlib (`ThreadingHTTPServer`).

#### Scenario: Неверный вход
- **WHEN** в `POST /predict` нет `as_of` или `client_id` не строка
- **THEN** ответ `400` с `error.code = invalid_request`

### Requirement: feature-service
`GET /features?client_id=&as_of=YYYY-MM-DD` на порту 8081 SHALL читать ключ `hw4:features:<client_id>:<as_of>T00:00:00` и отвечать `200 {"client_id", "as_of", "features"}`; при отсутствии ключа — `404 feature_not_found`; при ошибке Redis — `503 features_unavailable`.

#### Scenario: Вектор признаков
- **WHEN** запрашивается `client_id=A&as_of=2011-03-01`
- **THEN** `features` совпадает с эталоном фикстуры

### Requirement: model-service
`POST /predict {"model_name","model_version","features"}` и `POST /load {"model_name","model_version"}` на порту 8082 SHALL перед использованием проверять версию через `MlflowClient.get_model_version` (успех кэшируется на 1 секунду), скачивать `models:/<name>/<version>` и кэшировать конвейер в памяти. Отсутствующая версия (`RESOURCE_DOES_NOT_EXIST`, `INVALID_PARAMETER_VALUE`) SHALL давать `404 model_not_found`, недоступный MLflow — `503 model_unavailable`; несовпадение множества признаков со `schema.json` — `409 incompatible_model`. Переменные `MLFLOW_HTTP_REQUEST_MAX_RETRIES=0` и `MLFLOW_HTTP_REQUEST_TIMEOUT=5` SHALL задаваться до импорта mlflow. Ответ — `{"probability": predict_proba(row)[0][1]}`, где `row` — признаки в порядке `schema.json`, приведённые к float.

#### Scenario: MLflow остановлен
- **WHEN** контейнер `mlflow` остановлен и приходит `POST /predict` на gateway
- **THEN** ответ `503` с `error.code = model_unavailable`, а после запуска MLflow сервис восстанавливается

### Requirement: gateway health и model
`GET /health` SHALL отвечать `200 {"status":"ok","model_name","model_version"}` по последней строке `hw4.active_model` (по `id`), иначе `503 {"status":"not_ready"}`; ошибка Postgres SHALL давать `503 not_ready`. `GET /model` SHALL отвечать `200 {"model_name","model_version","activation_id","state_id"}` или `503 not_ready`.

#### Scenario: Нет активной версии
- **WHEN** таблица `hw4.active_model` пуста
- **THEN** `GET /health` возвращает `503 {"status": "not_ready"}`

### Requirement: gateway predict
`POST /predict {"client_id","as_of"}` SHALL проверить вход (строка `client_id`, дата `YYYY-MM-DD`), существование клиента по `SCAN hw4:features:<client_id>:*` (нет ключей — `404 client_not_found`, ошибка Redis — `503 features_unavailable`), получить признаки из feature-service (404 — `feature_not_found`, недоступен — `features_unavailable`), вызвать model-service с активной парой и ответить `200 {"client_id","as_of","probability","model_name","model_version","feature_key"}`, где `feature_key = "hw4:features:<client_id>:<as_of>"` с датой из запроса.

#### Scenario: Неизвестный клиент
- **WHEN** `client_id = NO_SUCH_CLIENT_HW4`
- **THEN** ответ `404 client_not_found`

#### Scenario: Нет ключа на дату
- **WHEN** клиент известен, а на дату нет снимка
- **THEN** ответ `404 feature_not_found`

### Requirement: gateway batch
`POST /predict/batch {"items": [...]}` SHALL отвечать `200 {"model_name","model_version","results"}`, где длина и порядок `results` совпадают с `items`, активная пара читается один раз на пакет, а каждый элемент — `{"index": i, "ok": true, <поля прогноза>, "result": <прогноз>}` или при ошибке `{"index": i, "ok": false, "client_id", "as_of", "status", "error": {"code","message"}}`; ошибка элемента MUST NOT ронять пакет.

#### Scenario: Смешанный пакет
- **WHEN** в пакете есть известная пара и неизвестный клиент
- **THEN** ответ `200`, первый элемент `ok: true`, второй `ok: false` с `error.code = client_not_found`

### Requirement: Идемпотентная активация
`POST /admin/activate {"model_name","model_version","activation_id"}` SHALL при уже известном `activation_id` вернуть сохранённые `model_name`, `model_version`, `state_id` без нового изменения; для нового — проверить загрузку через model-service `/load` (404 — `model_not_found`, иначе отказ — `model_unavailable`), вставить строку с новым `state_id` (uuid4) и вернуть `200 {"model_name","model_version","activation_id","state_id"}`. Имя модели вне `{hw4-logistic, hw4-boosting}` SHALL давать `404 model_not_found`. Состояние SHALL храниться в `hw4.active_model` (`id BIGSERIAL`, `activation_id UNIQUE`) и переживать перезапуск с сохранённым томом.

#### Scenario: Повтор activation_id
- **WHEN** дважды вызвана активация с одним `activation_id`
- **THEN** оба ответа содержат одинаковый `state_id`, а в таблице одна строка с этим `activation_id`
"""

HW4_DESIGN_INTRO = """# Design: HW4 — эталонная реализация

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
"""

HW4_DESIGN_DECISIONS = """## Ключевые решения (не менять)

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
"""

HW4 = {
    "project": "hw4",
    "change": "hw4-online-serving",
    "proposal": HW4_PROPOSAL,
    "tasks": HW4_TASKS,
    "specs": {
        "runtime-environment": HW4_SPEC_RUNTIME,
        "offline-features": HW4_SPEC_FEATURES,
        "model-registry": HW4_SPEC_MODELS,
        "serving-api": HW4_SPEC_SERVING,
    },
    "design_intro": HW4_DESIGN_INTRO,
    "design_decisions": HW4_DESIGN_DECISIONS,
    "embed": [
        "compose.yaml",
        "requirements.lock",
        "README.md",
        "config/",
        "airflow/",
        "spark/",
        "mlflow/",
        "offline/",
        "service/",
        "src/",
    ],
    "exclude": ["check.py", "checks/", "data/", "tests/", "versions.json", "TECHNICAL.md", ".gitignore"],
    "required": ["compose.yaml", "service/gateway/app.py", "src/hw4/common.py", "airflow/dags/hw4_training.py"],
}

# ===================================================================== HW5

HW5_PROPOSAL = """# HW5: поток транзакций и мониторинг данных

## Why

Проект HW4 обслуживает модель на офлайн-снимках. Теперь признаки должны
собираться из потока транзакций (Redis Streams) в постоянное состояние,
прогнозы — сохраняться неизменяемыми результатами по заданиям, а монитор —
отчитываться о качестве входа, сдвиге распределения, зрелых метках,
качестве и алертах. Всё это должно переживать SIGKILL и перезапуски без
потери и двойного учёта записей.

## What Changes

- Каталог `hw5/`: 16 сервисов (14 из HW4 + `stream-worker` на 8083 и
  `monitor` на 8084); наружу публикуется только `gateway:8080`.
- Модели не обучаются: `airflow-init` регистрирует `models/<name>/<version>/`
  в MLflow с теми же именами и версиями (идемпотентно).
- `stream-worker`: группа `hw5-workers` на `hw5:events` и `hw5:requests`,
  атомарная обработка записи одной транзакцией Postgres, журнал
  терминальных исходов, XACK после COMMIT, восстановление после SIGKILL,
  учебное время, точки паузы, ручки статуса и отказов.
- Задания прогноза: фиксация признаков при приёме и пары модели при первой
  непустой активации, неизменяемые результаты `GET /predictions/{request_id}`.
- `monitor`: отчёт `/monitor/report`, алерты `drift`, `input_quality`,
  `event_conflict`, `stream_lag`, подтверждение `ack`.
- `runbook.md` с разделами «Алерты», «Реакция», «Эскалация».
- Полная эталонная реализация — в `design.md` (каждый файл целиком).

## Capabilities

### New Capabilities

- `runtime-environment`: 16 сервисов, healthchecks, персистентность Redis/Postgres, регистрация моделей.
- `features`: правила восьми признаков HW5 (заказы по различным invoice_id) для офлайн-пути и потока.
- `event-stream`: приём событий, идентичность, закрытие дней, счётчики, восстановление, граница.
- `predictions`: задания, исходы ok/no_history, фиксация выбора, ожидание модели, результаты.
- `stream-control`: учебное время, точки паузы, статус и журнал отказов.
- `monitoring`: отчёт монитора, сдвиг, метки, качество, алерты и их подтверждение.
- `serving-api`: API HW4 в HW5 и модель по умолчанию до первичной активации.

## Impact

Новый каталог `hw5/` и `openspec/changes/hw5-transaction-stream/`; пакет HW4
переносится в `openspec/changes/archive/`. Файлы курса (`hw5/check.py`,
`hw5/checks/`, `hw5/data/`, `hw5/input/`, `hw5/models/`, `hw5/config/`,
`hw5/versions.json`, `hw5/TECHNICAL.md`, `hw5/.gitignore`) не изменяются.

## Non-goals

- Обучение и выпуск новых версий моделей.
- Распределённый Spark в пути признаков (кластер присутствует структурно).
"""

HW5_TASKS = """# Задачи HW5

Каждый файл создаётся точно по `design.md` (раздел «Эталонная реализация»):
содержимое байт в байт, сверка sha256 по перечню файлов. Файлы курса уже
лежат в `hw5/`; бинарные модели восстанавливаются из base64 только при их
отсутствии.

## 1. Окружение

- [ ] 1.1 Создать `hw5/compose.yaml` по design.md (16 сервисов, только `gateway` публикует `8080:8080`).
- [ ] 1.2 Создать `hw5/airflow/{Dockerfile,requirements.txt}` и `hw5/airflow/dags/hw5_models_check.py`.
- [ ] 1.3 Создать `hw5/spark/{Dockerfile,requirements.txt}` и `hw5/mlflow/{Dockerfile,requirements.txt}` (COPY от корня `hw5/`).
- [ ] 1.4 Создать `hw5/requirements.lock`.

## 2. Общий пакет `hw5/src/hw5`

- [ ] 2.1 `__init__.py`, `common.py`, `httpd.py`.
- [ ] 2.2 `features.py`, `temporal.py`.
- [ ] 2.3 `schema.py`, `register.py`.
- [ ] 2.4 `worker.py`, `monitoring.py`.

## 3. Офлайн-путь HW4

- [ ] 3.1 `hw5/offline/feature-build/{Dockerfile,requirements.txt,run.py}`.
- [ ] 3.2 `hw5/offline/feature-loader/{Dockerfile,requirements.txt,run.py}`.

## 4. Сервисы

- [ ] 4.1 `hw5/service/feature-service/{Dockerfile,requirements.txt,app.py}`.
- [ ] 4.2 `hw5/service/model-service/{Dockerfile,requirements.txt,app.py}`.
- [ ] 4.3 `hw5/service/gateway/{Dockerfile,requirements.txt,app.py}`.
- [ ] 4.4 `hw5/service/stream-worker/{Dockerfile,requirements.txt,app.py}`.
- [ ] 4.5 `hw5/service/monitor/{Dockerfile,requirements.txt,app.py}`.

## 5. Документация

- [ ] 5.1 `hw5/README.md` и `hw5/runbook.md` (разделы «Алерты», «Реакция», «Эскалация»).

## 6. Проверка

- [ ] 6.1 Сверить sha256 всех созданных файлов с перечнем в design.md.
- [ ] 6.2 Выполнить `sh check.sh HW5 --preflight-only`, затем `sh check.sh HW5` — все пункты PASS.
"""

HW5_SPEC_RUNTIME = """# runtime-environment

## ADDED Requirements

### Requirement: Состав сервисов
`hw5/compose.yaml` (имя проекта `hw5`) SHALL содержать 16 обязательных сервисов: `postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`, `seaweedfs`, `mlflow`, `redis`, `gateway` (8080), `feature-service` (8081), `model-service` (8082), `stream-worker` (8083), `monitor` (8084), `feature-build`, `feature-loader`. Только `gateway` SHALL публиковать порт (`8080:8080`).

#### Scenario: Preflight
- **WHEN** запускается `sh check.sh HW5 --preflight-only`
- **THEN** проверки C1, C2 и C3 проходят

### Requirement: Одноразовые сервисы и зависимости
`feature-build`, `feature-loader` и `airflow-init` SHALL завершаться с кодом 0. `gateway` SHALL зависеть от `feature-build`, `feature-loader` и `airflow-init` (`service_completed_successfully`), от `feature-service` и `model-service` (`service_healthy`) и от `postgres` (`service_healthy`). `stream-worker` и `monitor` SHALL зависеть от `redis` и `postgres` с `condition: service_healthy`.

#### Scenario: gateway после регистрации моделей
- **WHEN** `airflow-init` завершился с кодом 0
- **THEN** compose запускает `gateway`

### Requirement: Healthchecks всех долгоживущих сервисов
Каждый долгоживущий сервис SHALL иметь healthcheck: `feature-service`, `model-service` и `gateway` — GET `/livez` на своём порту; `stream-worker` — GET `http://127.0.0.1:8083/health` (200, когда группы созданы); `monitor` — GET `http://127.0.0.1:8084/health`; инфраструктура — как в HW4 (SeaweedFS по `127.0.0.1:8333`).

#### Scenario: Стек healthy
- **WHEN** выполняется `docker compose up --wait`
- **THEN** все долгоживущие сервисы переходят в healthy

### Requirement: Вход и монтирования
Вход SHALL монтироваться как `${HW5_INPUT_DIR:-${HW4_INPUT_DIR:-./input}}:/input:ro` в `feature-build`, `stream-worker`, `monitor` и сервисы Airflow; каталог моделей — `./models:/models:ro` в сервисы Airflow. Runtime-монтирования в `/opt` MUST NOT использоваться: код копируется при сборке (`COPY src /opt/hw5/src`, контекст `.`). Все Dockerfile SHALL указывать пути `COPY` от корня `hw5/` (например `COPY mlflow/requirements.txt`, `COPY spark/requirements.txt`).

#### Scenario: Локальная проверка задаёт HW4_INPUT_DIR
- **WHEN** задана только переменная `HW4_INPUT_DIR`
- **THEN** её каталог монтируется в `/input` только для чтения

### Requirement: Персистентность
Redis SHALL запускаться с `redis-server --appendonly yes --appendfsync always --dir /data` на томе `redis-data`; Postgres — на томе `postgres-data`. Записи потоков, pending-список и consumer groups SHALL переживать `docker compose stop/start` и `down` без `-v`.

#### Scenario: Рестарт без потери томов
- **WHEN** стек остановлен и запущен с сохранёнными томами
- **THEN** счётчики `/stream/status`, активная версия и группа `hw5-workers` сохраняются, а повтор принятого события даёт `duplicate`

### Requirement: Регистрация моделей без обучения
`airflow-init` SHALL выполнять `airflow db migrate`, создание пользователя и `python -m hw5.register /models`: для каждого `models/<name>/<version>/` сверить sha256 файлов с `manifest.json`, пропустить уже зарегистрированную версию, иначе залогировать `pipeline.joblib`, `schema.json`, `manifest.json` в run эксперимента `hw5-provided-models` и создать версию модели с источником `runs:/<run_id>/`. Повторный `up` MUST NOT создавать новых версий.

#### Scenario: Модели курса в MLflow
- **WHEN** `airflow-init` завершился
- **THEN** в MLflow есть `hw4-logistic` v1 и `hw4-boosting` v1 с артефактами из `models/`

### Requirement: Версии
Сервисы SHALL использовать образы и пакеты HW4 (Python 3.12, mlflow 2.22.0, scikit-learn 1.5.2, numpy 1.26.4, scipy 1.14.1, pandas 2.1.4, pyarrow 19.0.0, joblib 1.4.2, boto3 1.36.3, redis 5.2.1, psycopg2-binary 2.9.9; в образе MLflow — sqlalchemy 2.0.55 и alembic 1.20.1).

#### Scenario: Предоставленная модель применяется
- **WHEN** `pipeline.joblib` из `models/hw4-logistic/1` применяется к признакам эталона
- **THEN** вероятность совпадает с `data/expected.json` с допуском 1e-9
"""

HW5_SPEC_FEATURES = """# features

## ADDED Requirements

### Requirement: Классификация строк HW5
Строка SHALL быть покупкой, если `invoice_id` не начинается с `C` (без учёта регистра), `quantity > 0` и `unit_price > 0`; отменой — если `invoice_id` начинается с `C`, `quantity != 0` и `unit_price != 0`; иначе строка не покупка и не отмена и в агрегаты не входит.

#### Scenario: Нулевая строка
- **WHEN** приходит строка с `quantity = 0`
- **THEN** она не меняет признаков

### Requirement: Восемь признаков по различным заказам
Для клиента и даты `as_of` система SHALL считать по дню события с окнами `[as_of-90, as_of)` и `[as_of-30, as_of)`: `order_count_90d` и `order_count_30d` — число различных `invoice_id` покупок в окне (заказ остаётся в окне, пока в окне есть хотя бы одна его строка); `total_amount_90d`, `total_amount_30d` — точная сумма `Decimal(quantity) * unit_price` с шестью знаками; `average_order_amount_90d` — `total_amount_90d / order_count_90d`, half-even, два знака, `0.00` при нуле; `distinct_stock_codes_90d` — различные `stock_code` покупок; `return_rate_90d` — различные `invoice_id` отмен / (заказы + различные отмены), half-even, шесть знаков; `days_since_last_order` — дни от последнего дня покупки строго до `as_of` (вся история), `-1` если покупок нет. Расчёт MUST NOT использовать float.

#### Scenario: Три строки одного заказа
- **WHEN** у клиента три строки одного `invoice_id` в окне
- **THEN** `order_count_90d = 1`, а суммы учитывают все три строки

### Requirement: Офлайн-путь на тех же правилах
`feature-build` SHALL считать признаки снимков `request.json` тем же модулем (популяция — клиенты с покупкой или отменой строго до `as_of`) и писать `offline/features/features.parquet` (int64 и decimal128 как в HW4); `feature-loader` — ключи `hw4:features:<client_id>:<as_of>`. Оба SHALL завершаться через `os._exit` после сброса stdout/stderr.

#### Scenario: Офлайн-эталон
- **WHEN** feature-build считает toy-вход `hw5/input`
- **THEN** у клиента `A` на `2011-03-01` `order_count_90d=3`, `total_amount_90d=55.000000`, `return_rate_90d=0.250000`
"""

HW5_SPEC_STREAM = """# event-stream

## ADDED Requirements

### Requirement: Consumer group
При старте `stream-worker` SHALL создать группу `hw5-workers` на `hw5:events` и `hw5:requests` (`XGROUP CREATE ... 0 MKSTREAM`, `BUSYGROUP` игнорируется), забрать неподтверждённые записи любого потребителя (`XAUTOCLAIM ... 0` до курсора `0-0`) под постоянным именем `stream-worker` и перечитать свою историю pending с ID `0` до чтения новых (`>`).

#### Scenario: Группы есть
- **WHEN** стек поднят
- **THEN** `XINFO GROUPS` обоих потоков содержит `hw5-workers`

### Requirement: Схема события
Запись SHALL нести поле `payload` с JSON-объектом ровно из ключей `event_id`, `invoice_id`, `stock_code`, `description`, `quantity`, `invoice_at`, `unit_price`, `customer_id`, `country`: строки — string, `quantity` — целое (не bool), `unit_price` — строка `-?\\d+\\.\\d{6}`, `invoice_at` — `YYYY-MM-DDTHH:MM:SS`, `event_id` непустой. Иначе исход SHALL быть `invalid_event` (счётчики `invalid_events`, `received_total`, окно), с записью в журнал отказов.

#### Scenario: Лишний ключ
- **WHEN** в payload есть дополнительный ключ
- **THEN** исход `invalid_event`, состояние признаков не меняется

### Requirement: Идентичность события
Повтор известного `event_id` с тем же содержимым (строки посимвольно, `quantity` как целое, `unit_price` по числовому значению, порядок ключей неважен) SHALL давать `duplicate` (`duplicates += 1`) без изменения состояния; другое содержимое — `conflict` (`conflicts += 1`, отказ `reason=conflict`), принятое содержимое не меняется. Порядок проверок: схема → идентичность → закрытие → приём.

#### Scenario: Конфликт
- **WHEN** приходит известный `event_id` с другой `quantity`
- **THEN** исход `conflict`, признаки клиента не меняются

### Requirement: Закрытые дни и приём
Новое событие с днём `< closed_until` SHALL отклоняться как `closed_past` (`closed_past_rejected += 1`). Иначе событие SHALL приниматься в `hw5.events`: пустой `customer_id` — `unattributed += 1`, иначе `attributed_new += 1` и дополнительно `non_purchase_rows` (не покупка и не отмена) или `cancellations` (отмена). События с днём в будущем относительно `now` принимаются и входят в признаки, когда `as_of` их догонит.

#### Scenario: Поздняя покупка
- **WHEN** приходит покупка с днём `< now` и `>= closed_until`
- **THEN** она принимается и входит в следующий снимок

### Requirement: Атомарность и подтверждение
Обработка каждой записи SHALL выполняться одной транзакцией Postgres: эффект, фиксация `event_id`, счётчики `hw5.counters` и строка журнала `hw5.journal (stream, entry_ms, entry_seq, outcome, terminal)`; `XACK` SHALL выполняться только после `COMMIT`. Повторная доставка записи с уже записанным журналом SHALL только подтверждаться. Каждая запись события учитывается в `received_total` и окне `window_received` ровно один раз.

#### Scenario: SIGKILL после записи состояния
- **WHEN** worker убит после COMMIT, до XACK, и перезапущен
- **THEN** запись подтверждается без второго применения, `received_total` не удваивается

### Requirement: Граница обработки
`last_event_id` и `last_request_id` в `/stream/status` SHALL быть непрерывной границей: наибольший ID, до которого все известные записи потока терминальны (если есть нетерминальная запись — наибольший терминальный ID меньше неё; иначе максимальный терминальный; при пустом журнале `0-0`). `events_pending` и `requests_pending` SHALL браться из `XPENDING`.

#### Scenario: Достигнутая граница
- **WHEN** все поданные записи обработаны
- **THEN** `last_event_id` не меньше ID последнего XADD и `events_pending = 0`

### Requirement: Устойчивость к сбоям хранилищ
Ошибка Postgres или Redis в итерации SHALL закрывать соединение, сбрасывать курсоры истории на `0` и повторять итерацию через секунду без потери записей.

#### Scenario: Перезапуск Postgres
- **WHEN** Postgres кратковременно недоступен
- **THEN** после восстановления необработанные записи обрабатываются ровно один раз
"""

HW5_SPEC_PREDICTIONS = """# predictions

## ADDED Requirements

### Requirement: Схема и идентичность задания
Запись `hw5:requests` SHALL нести `payload` ровно с ключами `request_id`, `client_id`, `as_of` (строки, `request_id` и `client_id` непустые, `as_of` — дата `YYYY-MM-DD`); иначе `invalid_request` (`requests_invalid += 1`). Повтор известного `request_id` с тем же содержимым SHALL подтверждаться сразу (исход `repeat`), с другим — `conflict` (`requests_conflict += 1`). Новое задание с `as_of != now` SHALL отклоняться как `invalid_request`.

#### Scenario: Конфликт задания
- **WHEN** известный `request_id` приходит с другим `client_id`
- **THEN** `requests_conflict` растёт, исходный результат не меняется

### Requirement: Фиксация признаков и исход
При приёме система SHALL в той же транзакции посчитать признаки клиента по принятым событиям с днём `< as_of`. Если `order_count_90d = 0` — исход `no_history`: результат пишется сразу (`features`, `model_name`, `model_version`, `probability` — null). Иначе исход `ok`: признаки сохраняются в `hw5.requests`, пара модели фиксируется из последней строки `hw4.active_model`, если она есть.

#### Scenario: no_history
- **WHEN** у клиента нет покупок в окне 90 дней
- **THEN** `GET /predictions/<id>` возвращает `status=no_history` с null-полями модели

### Requirement: Ожидание без блокировки потока
Задание `ok` без активной версии или при недоступной модели SHALL ждать: исходная запись остаётся неподтверждённой, повторы — не чаще раза в `MODEL_RETRY_SECONDS` (1 с) с таймаутом вызова `MODEL_TIMEOUT` (3 с); события и `no_history` SHALL обрабатываться дальше. Пара фиксируется при первом чтении непустой `hw4.active_model` и затем MUST NOT меняться, даже при смене активной версии.

#### Scenario: Модель недоступна
- **WHEN** model-service остановлен и приходит задание ok
- **THEN** `GET /predictions/<id>` даёт `{"request_id","status":"pending"}`, `requests_pending = 1`, а после восстановления сохраняется ровно один результат

### Requirement: Неизменяемый результат
Результат SHALL записываться в `hw5.predictions` один раз на `request_id` (`ON CONFLICT DO NOTHING`, `predictions_written += 1` только при вставке) телом `{"request_id","client_id","as_of","status","features","model_name","model_version","probability","educational_now","created_at"}`, где `probability` — float из model-service, `educational_now` — `now` на момент приёма. Редоставка исходной записи принятого задания SHALL продолжаться по сохранённому выбору.

#### Scenario: Переключение посреди потока
- **WHEN** пара задания зафиксирована как logistic, а затем активирован boosting
- **THEN** результат задания рассчитан logistic, новые задания — boosting

### Requirement: Чтение результата
`GET /predictions/{request_id}` на gateway SHALL возвращать сохранённое тело; для принятого задания без результата — `200 {"request_id","status":"pending"}`; для непринятого — `404 prediction_not_found`.

#### Scenario: Неизвестный request_id
- **WHEN** запрашивается ID, которого не было в потоке
- **THEN** ответ `404` с `error.code = prediction_not_found`
"""

HW5_SPEC_CONTROL = """# stream-control

## ADDED Requirements

### Requirement: Учебное время
`hw5.clock` SHALL хранить `now`, `closed_until`, `observed_until`, `reference_until`; начальные значения (`now = closed_until = observed_from`) берутся из `request.json` только в чистой среде (`ON CONFLICT DO NOTHING`). `POST /admin/time {"now","closed_until"}` SHALL принимать только даты `YYYY-MM-DD` с `now`, `closed_until` монотонно неубывающими, `closed_until <= now` и `closed_until <= observed_until`; иначе `400 invalid_request`. Ответ — `200 {"now","closed_until"}`.

#### Scenario: Закрытие позже observed_until
- **WHEN** `closed_until` больше `observed_until`
- **THEN** ответ `400 invalid_request`, время не меняется

### Requirement: Оценка при продвижении времени
При изменении времени worker SHALL до ответа: оценить закрывающееся окно `input_quality`, обнулить `window_received`/`window_invalid`, применить новое время и затем оценить `drift`, `stream_lag`, `event_conflict`.

#### Scenario: Окно с ошибками
- **WHEN** в окне 44 записи и 3 `invalid_event` и время продвигается
- **THEN** открывается один алерт `input_quality`

### Requirement: Точки паузы
`POST /admin/pause {"point","kind"}` SHALL взводить одну из точек `after_receive` (с `kind` `event` или `request`), `after_state_write`, `after_choice_write`, `after_result_write_before_ack` и отвечать `{"armed": true, "point", "kind"}`. Срабатывание SHALL быть однократным и останавливать весь цикл обработки до `POST /admin/resume`; `GET /admin/pause` отвечает `{"armed","point","kind","paused_at","detail"}`. Точка живёт в памяти процесса и не переживает рестарт.

#### Scenario: Пауза после фиксации выбора
- **WHEN** взведена `after_choice_write` и пришло задание ok
- **THEN** `paused_at` заполнен, а после SIGKILL и рестарта задание завершается по сохранённому выбору

### Requirement: Статус и отказы
`GET /stream/status` SHALL отвечать `now`, `closed_until`, `events_pending`, `requests_pending`, `received_total`, `invalid_events`, `conflicts`, `closed_past_rejected`, `duplicates`, `unattributed`, `attributed_new`, `requests_invalid`, `requests_conflict`, `predictions_written`, `last_event_id`, `last_request_id`. `GET /stream/rejections?limit=N` SHALL отвечать `{"rejections": [{"id","kind","reason","ref","at"}]}` в порядке от новых к старым, где `id` — ID записи потока.

#### Scenario: Отказ виден по ID
- **WHEN** событие отклонено как conflict
- **THEN** первый элемент `/stream/rejections` имеет `kind=event`, `reason=conflict`, и `XRANGE` по его `id` возвращает запись
"""

HW5_SPEC_MONITORING = """# monitoring

## ADDED Requirements

### Requirement: Отчёт монитора
`GET /monitor/report` на порту 8084 SHALL отвечать объектом с `now`, `closed_until`, `input_quality` (счётчики потока и `since_last_advance {"received","invalid_events"}`), `drift`, `predictions`, `stream_health` (`events_pending`, `requests_pending`, `oldest_pending_idle_seconds` — максимальное idle по XPENDING, 0 при пустом), `labels`, `quality`.

#### Scenario: Отчёт toy-проверки
- **WHEN** после проверки T1–T4 запрашивается отчёт
- **THEN** время, счётчики, predictions и stream_health совпадают с независимым расчётом

### Requirement: Сдвиг распределения
`drift` SHALL сравнивать доли клиентов по интервалам `order_count_90d` `[0]`, `[1]`, `[2-3]`, `[4-7]`, `[8+]`: эталон на `reference_until`, текущее — на `now`; популяция — клиенты с приписанным принятым событием с днём строго до даты расчёта. Статистика — half L1, считается точными дробями; `null` при пустой популяции. Эталон SHALL быть замороженным (`frozen`), когда `closed_until >= reference_until`. Статус: `insufficient_data` при `n < 200` в любом периоде или null; `drift` при frozen и статистике `>= 0.20`; иначе `ok`. Поля: `status`, `statistic`, `threshold`, `min_observations`, `reference {from, until, n, bins, frozen}`, `current {n, bins}`.

#### Scenario: Сдвиг на замороженном эталоне
- **WHEN** эталон заморожен, статистика `0.900894`, в обоих периодах не меньше 200 клиентов
- **THEN** `status = drift` и открывается один алерт `drift` severity critical

### Requirement: Прогнозы в отчёте
`predictions` SHALL содержать `total`, `ok`, `no_history` и `by_version {name: {version: {count, mean_probability, histogram}}}` с гистограммой по интервалам `[0,0.2)`, `[0.2,0.4)`, `[0.4,0.6)`, `[0.6,0.8)`, `[0.8,1]`, заданным явными сравнениями.

#### Scenario: Две версии
- **WHEN** сохранены прогнозы logistic и boosting
- **THEN** `by_version` содержит обе версии со своими счётчиками

### Requirement: Зрелые метки и качество
Метка прогноза `ok` с датой `t` SHALL считаться зрелой, только если `now >= t+30` и `closed_until >= t+30`; метка = покупка клиента с днём в `[t, t+30)`. `labels {matured, immature}`. `quality.by_version` SHALL содержать для каждой версии с зрелыми метками `{n, log_loss, roc_auc, status}`: log loss с клиппингом 1e-12, ROC-AUC с половинным вкладом ничьих; при одноклассовом наборе `status = not_assessed` и обе метрики `null` (не ноль).

#### Scenario: Одноклассовый набор
- **WHEN** у версии зрелые метки только одного класса
- **THEN** `status = not_assessed`, `log_loss = null`, `roc_auc = null`

### Requirement: Алерты
Алерты SHALL храниться в `hw5.alerts` с полями ответа `id` (`<kind>-<seq>`), `kind`, `severity`, `reason`, `opened_at`, `status` (`open`/`acknowledged`), `acked_at`. Пока открыт алерт kind, новый того же kind MUST NOT создаваться. `drift` (critical): условие статуса `drift`. `input_quality` (warning): при закрытии окна `received >= 20` и `invalid*20 >= received`. `event_conflict` (warning): `conflicts + requests_conflict` больше значения, сохранённого при последнем открытии. `stream_lag` (warning): `oldest_pending_idle_seconds >= 120`. Оценка `drift`, `stream_lag`, `event_conflict` SHALL выполняться при каждом `GET /monitor/report` и `GET /monitor/alerts` под advisory-блокировкой Postgres.

#### Scenario: Конфликт после ack
- **WHEN** алерт event_conflict подтверждён и счётчик конфликтов снова вырос
- **THEN** открывается новый алерт с новым `id`, прежний остаётся `acknowledged`

### Requirement: Подтверждение алерта
`POST /monitor/alerts/{id}/ack` SHALL переводить алерт в `acknowledged` с `acked_at`; повторный ack возвращает тот же `acked_at`; неизвестный `id` — `404 alert_not_found`. Состояние SHALL переживать рестарт монитора.

#### Scenario: Идемпотентный ack
- **WHEN** алерт подтверждён дважды
- **THEN** оба ответа содержат одинаковый `acked_at`

### Requirement: Runbook
`hw5/runbook.md` SHALL содержать разделы `## Алерты`, `## Реакция`, `## Эскалация` с описанием каждого kind, действий оператора и сроков эскалации.

#### Scenario: Структура runbook
- **WHEN** проверка C2 читает runbook
- **THEN** все три раздела найдены
"""

HW5_SPEC_SERVING = """# serving-api

## ADDED Requirements

### Requirement: API HW4 сохраняется
gateway, feature-service и model-service SHALL сохранять контракт HW4 (эндпоинты, единый формат ошибок, поэлементный batch с `index`/`ok`/`result`, идемпотентная активация, `503 features_unavailable` при отказе Redis, `503 model_unavailable` при остановленном MLflow).

#### Scenario: Регрессия HW4
- **WHEN** сервер прогоняет проверки HW4 на проекте HW5
- **THEN** B1–B4, S1–S4, E1–E3, V1–V2, R1, D1–D2 проходят

### Requirement: Модель по умолчанию до активации
До первой строки `hw4.active_model` gateway SHALL обслуживать `/health` и синхронный `/predict` моделью по умолчанию из `config/models.json` (`default_model`, `default_version`), если model-service `/load` для неё отвечает 200; потоковые задания `ok` SHALL ждать именно строки активации. После активации используется активная версия.

#### Scenario: Health до активации
- **WHEN** стек поднят, а `POST /admin/activate` ещё не вызывался
- **THEN** `GET /health` возвращает `200 {"status":"ok","model_name":"hw4-logistic","model_version":"1"}`

### Requirement: Порядок признаков модели
model-service SHALL брать порядок признаков из `schema.json["feature_order"]` (модели курса), а при его отсутствии — из `schema.json["features"]`; пустой или отсутствующий порядок — `409 incompatible_model`.

#### Scenario: Модель курса
- **WHEN** применяется `models/hw4-logistic/1` к признакам `r-chk-1`
- **THEN** вероятность равна `0.6069588641984575` с допуском 1e-9
"""

HW5_DESIGN_INTRO = """# Design: HW5 — эталонная реализация

Этот документ — источник истины для генерации проекта. Реализация уже
зачтена сервером курса (HW5, 13 баллов). Задача генерации — воссоздать
каждый перечисленный файл **ровно** с приведённым содержимым; не
переписывать, не «улучшать», не менять версии. Файлы курса
(`hw5/check.py`, `hw5/checks/`, `hw5/data/`, `hw5/input/`,
`hw5/versions.json`, `hw5/TECHNICAL.md`, `hw5/.gitignore`) уже лежат в
репозитории. `hw5/config/models.json` и бинарные модели `hw5/models/`
встроены ниже на случай их отсутствия (сверка sha256 обязательна).

## Context

Стек HW4 (Postgres, Redis, SeaweedFS, MLflow 2.22, Airflow 2.10.5, Spark,
gateway/feature-service/model-service) + `stream-worker` и `monitor`.
Состояние потока — в Postgres (`hw5.*`), потоки — Redis Streams с AOF.
"""

HW5_DESIGN_DECISIONS = """## Ключевые решения (не менять)

- Атомарность: каждая запись потока обрабатывается одной транзакцией
  Postgres (эффект, фиксация id, счётчики, журнал терминальных исходов с
  ключом из ID записи), `XACK` идёт после `COMMIT`. Повторная доставка
  опознаётся по журналу.
- Восстановление: постоянное имя потребителя `stream-worker`. На старте
  `XAUTOCLAIM` с min-idle 0, затем чтение своей истории pending с ID `0`,
  затем `>`.
- Задания `ok` ждут в очереди повторов внутри процесса, исходная запись
  остаётся pending (отсюда `requests_pending`). Пара модели фиксируется
  при первом чтении непустой `hw4.active_model` и больше не меняется.
- Пауза останавливает единственный поток обработки (`threading.Event`).
  HTTP-ручки работают в отдельном потоке.
- `input_quality` оценивается только при продвижении времени: сначала
  окно, затем обнуление, затем новое время, затем остальные kind.
- Качество при одноклассовом наборе — `not_assessed` с `null` в **обеих**
  метриках (TECHNICAL.md §11, серверная проверка Y1). Эталон открытого
  сценария `drift` в `data/expected.json` даёт там `log_loss` числом,
  следовать надо контракту.
- Порядок признаков моделей курса — `schema.json["feature_order"]`.
- До первичной активации `/health` gateway отвечает моделью по умолчанию
  из `config/models.json`: локальная проверка ждёт `/health = 200` до
  вызова `/admin/activate`.
- Redis: `--appendonly yes --appendfsync always`.
- Все Dockerfile копируют файлы от корня `hw5/`, включая
  `COPY mlflow/requirements.txt` и `COPY spark/requirements.txt`.
- Одноразовые `feature-build`/`feature-loader` выходят через `os._exit`,
  чтобы остановка потоков pyarrow не меняла код выхода.
- Docker Desktop: SeaweedFS отказывает в записи (`no volume server
  capacity`), если в VM мало места. Перед прогоном освободите диск
  (`docker builder prune`, `docker image prune`).
"""

HW5 = {
    "project": "hw5",
    "change": "hw5-transaction-stream",
    "proposal": HW5_PROPOSAL,
    "tasks": HW5_TASKS,
    "specs": {
        "runtime-environment": HW5_SPEC_RUNTIME,
        "features": HW5_SPEC_FEATURES,
        "event-stream": HW5_SPEC_STREAM,
        "predictions": HW5_SPEC_PREDICTIONS,
        "stream-control": HW5_SPEC_CONTROL,
        "monitoring": HW5_SPEC_MONITORING,
        "serving-api": HW5_SPEC_SERVING,
    },
    "design_intro": HW5_DESIGN_INTRO,
    "design_decisions": HW5_DESIGN_DECISIONS,
    "embed": [
        "compose.yaml",
        "requirements.lock",
        "README.md",
        "runbook.md",
        "config/models.json",
        "models/*/*/schema.json",
        "models/*/*/manifest.json",
        "airflow/",
        "spark/",
        "mlflow/",
        "offline/",
        "service/",
        "src/",
    ],
    "embed_binary": ["models/*/*/pipeline.joblib"],
    "exclude": ["check.py", "checks/", "data/", "input/", "tests/", "versions.json", "TECHNICAL.md", ".gitignore"],
    "required": ["compose.yaml", "runbook.md", "service/stream-worker/app.py", "src/hw5/worker.py", "models"],
}

PACKAGES = {"hw4": HW4, "hw5": HW5}


def main() -> int:
    if len(sys.argv) < 2 or sys.argv[1] not in PACKAGES:
        print(__doc__)
        return 2
    repo = Path(sys.argv[2] if len(sys.argv) > 2 else ".").resolve()
    cfg = PACKAGES[sys.argv[1]]
    if not (repo / cfg["project"]).is_dir():
        raise SystemExit(f"нет каталога {repo / cfg['project']} — запускайте из корня репозитория")
    target = write_package(cfg, repo)
    size = sum(p.stat().st_size for p in target.rglob("*") if p.is_file())
    print(f"готово: {target.relative_to(repo)} ({size // 1024} КБ)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
