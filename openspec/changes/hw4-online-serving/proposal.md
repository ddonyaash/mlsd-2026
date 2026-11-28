# HW4: онлайн-хранилище признаков и сервис применения модели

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
