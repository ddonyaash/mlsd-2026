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
