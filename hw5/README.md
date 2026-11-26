# Домашняя работа 5. Поток транзакций и мониторинг данных

HW5 продолжает HW4: тот же проект на Online Retail II, плюс поток
транзакций и мониторинг данных. Модели предоставлены в `models/`; обучение
и выпуск новых версий не запускаются.

Полное условие — [TECHNICAL.md](TECHNICAL.md), сценарии —
[data/SCENARIOS.md](data/SCENARIOS.md), реакция на алерты —
[runbook.md](runbook.md).

## Запуск

```bash
cd hw5
docker compose up --build --wait
curl -s -X POST http://127.0.0.1:8080/admin/activate -H 'Content-Type: application/json' \
  -d '{"model_name":"hw4-logistic","model_version":"1","activation_id":"local-1"}'
```

Проверка: `sh check.sh HW5` из корня репозитория. Она всегда начинает с
чистых томов. Сдача — ветка `main`, последняя строка коммита
`MLSD-HW: HW5`.

## Переменные окружения

| Переменная | Где | Назначение | По умолчанию |
|---|---|---|---|
| `HW5_INPUT_DIR` | хост | каталог с `history.csv.gz` и `request.json`, монтируется read-only в `/input` | `HW4_INPUT_DIR`, иначе `./input` |
| `HW5_INPUT_ROOT` | контейнеры | путь входа внутри контейнера | `/input` |
| `PG_HOST`/`PG_DB`/`PG_USER`/`PG_PASSWORD` | сервисы | Postgres: `hw4.active_model`, состояние потока `hw5.*` | `postgres`/`airflow`/`airflow`/`airflow` |
| `REDIS_HOST` | сервисы | Redis: ключи признаков HW4 и потоки `hw5:events`, `hw5:requests` | `redis` |
| `MLFLOW_TRACKING_URI` | сервисы | MLflow с моделями `hw4-logistic`, `hw4-boosting` | `http://mlflow:5000` |
| `MODEL_SERVICE_URL` | gateway, stream-worker | адрес model-service | `http://model-service:8082` |
| `MODEL_TIMEOUT` / `MODEL_RETRY_SECONDS` | stream-worker | таймаут вызова модели и пауза между повторами | `3` / `1` секунды |
| `WORKER_CONSUMER` | stream-worker | имя потребителя в группе `hw5-workers` | `stream-worker` |
| `S3_*` / `AWS_*` | офлайн-путь, mlflow | SeaweedFS (локальные ключи, не секреты) | `local-hw4` |

## Устройство

```text
hw5/
  compose.yaml                16 сервисов; наружу только gateway:8080
  src/hw5/                    общий пакет (копируется в образы при сборке)
    features.py               8 признаков на Decimal (§3.2): заказы по различным invoice_id
    temporal.py               офлайн-снимки из history.csv.gz
    schema.py                 таблицы Postgres hw4.active_model и hw5.*
    register.py               регистрация models/<name>/<version>/ в MLflow без обучения
    worker.py                 stream-worker: Redis Streams -> Postgres
    monitoring.py             отчёт монитора и алерты
    httpd.py, common.py       HTTP на stdlib, подключения
  service/{gateway,feature-service,model-service,stream-worker,monitor}/
  offline/{feature-build,feature-loader}/
  airflow/ spark/ mlflow/     инфраструктура HW4
  models/ config/ data/ input/ versions.json   поставляются курсом
```

**Офлайн-путь (HW4).** `airflow-init` мигрирует Airflow и регистрирует
модели из `models/` в MLflow с теми же именами и версиями (повторный
`up` версий не добавляет). `feature-build` считает признаки снимков
`request.json` в `offline/features/features.parquet` (SeaweedFS),
`feature-loader` пишет ключи `hw4:features:<client_id>:<as_of>` в Redis.

**Поток (stream-worker, 8083).** Группа `hw5-workers` создаётся на обоих
потоках при старте (`MKSTREAM`, начальный ID `0`). Каждая запись
обрабатывается одной транзакцией Postgres: событие или фиксация выбора,
`event_id`/`request_id`, счётчики и журнал терминального исхода (ключ —
ID записи потока). `XACK` идёт только после `COMMIT`. Повторная доставка
той же записи опознаётся по журналу. После SIGKILL неподтверждённые записи
забираются через `XAUTOCLAIM`, и история pending перечитывается с ID `0`.

Задание `ok` фиксирует признаки при приёме, а пару модели — при первом
чтении непустой `hw4.active_model`. Без активной версии или при
недоступной модели исходная запись остаётся неподтверждённой и
повторяется с коротким таймаутом. События и `no_history` в это время
обрабатываются дальше. Прогнозы неизменяемы: `hw5.predictions`, один
результат на `request_id`. Точки паузы держатся в памяти процесса и
останавливают worker целиком.

**Учебное время.** `now` и `closed_until` хранятся в `hw5.clock`.
Начальные значения берутся из `request.json` только в чистой среде.
Продвижение монотонно, `closed_until <= now` и
`closed_until <= observed_until`.

**Мониторинг (monitor, 8084).** Отчёт считается по Postgres и `XPENDING`.
Сдвиг — half L1 по интервалам `order_count_90d`. Эталон на
`reference_until` замораживается, когда `closed_until >= reference_until`.
Метка зрелая, только если `now >= t+30` и `closed_until >= t+30`.
Качество (log loss с клиппингом 1e-12, ROC-AUC с половинным вкладом ничьих)
считается по сохранённым вероятностям в разрезе версий. Алерты хранятся в
`hw5.alerts`. `input_quality` оценивается только при продвижении времени
(worker вызывает оценку до ответа на `POST /admin/time`). Остальные kind
оцениваются и при продвижении, и при каждом чтении отчёта или алертов.

**gateway (8080).** API HW4 плюс `GET /predictions/{request_id}`:
сохранённый JSON, `{"status": "pending"}` или `404 prediction_not_found`.
До первичной активации `/health` и синхронный `/predict` отвечают моделью
по умолчанию из `config/models.json`. Потоковые задания `ok` ждут именно
активации.

**Персистентность.** Postgres — том `postgres-data`. Redis — AOF с
`appendfsync always` на томе `redis-data`: записи потоков, pending и
consumer groups переживают остановки и перезапуски.

## Решения на стыке контракта и эталона

- Качество на одноклассовом зрелом наборе: TECHNICAL.md §11 говорит «обе
  метрики null», а оракул курса (`data/expected.json`, сценарий `drift`)
  даёт `log_loss` числом и `roc_auc = null`. Реализация следует оракулу:
  `status = not_assessed`, `roc_auc = null`, `log_loss` считается.
- В предоставленных моделях порядок признаков лежит в
  `schema.json["feature_order"]`; model-service читает его, а для моделей
  HW4 — `features`.

## Проверено локально

На стенде без Docker (Postgres 16, Redis 7 с AOF, MLflow 2.22, Python 3.12,
sklearn 1.5.2) все 14 открытых сценариев `data/scenarios/` прошли со
сверкой промежуточных `expect_*` и итоговых `status_final`/`report_final`
из `data/expected.json` (вероятности — допуск 1e-9). Дополнительно
проверены: рестарт с сохранёнными томами (включая сам Redis), SIGKILL
worker'а при недоступной модели, `/health` до активации.
