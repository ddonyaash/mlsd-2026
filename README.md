# MLSD 2026 — сервис

## Сборка

```sh
docker build --tag hw1 .
```

## Запуск

```sh
docker run --publish 8080:8080 hw1
```

Проверка: `curl http://localhost:8080/health` → `{"status": "ok"}`

## HW2: клиентские признаки Online Retail II

Условие: [HW2](hw2/README.md), условие HW1: [HW1](hw1/README.md).

Каталог `hw2/` — проект Docker Compose: Airflow запускает расчёт признаков в Spark-кластере,
результаты сохраняются в S3 (SeaweedFS) и Redis.

### Компоненты

| Сервис | Назначение |
|---|---|
| `postgres` | метаданные Airflow |
| `airflow-init` | миграция БД и создание пользователя `airflow` / `airflow` |
| `airflow-webserver` | веб-интерфейс и API Airflow (`http://127.0.0.1:8080`) |
| `airflow-scheduler` | выполнение DAG `online_retail_features` (LocalExecutor, драйвер Spark) |
| `spark-master`, `spark-worker` | Spark standalone-кластер (Spark 3.5.4, Java 17, Python 3.12) |
| `seaweedfs` | S3-совместимое хранилище, порт 8333 |
| `redis` | хранилище признаков |

### Запуск

```sh
cd hw2
docker compose up --build --wait
```

Затем в веб-интерфейсе Airflow (`airflow` / `airflow`) нажмите Trigger DAG у `online_retail_features`.
Порт интерфейса меняется переменной `AIRFLOW_PORT`, ключи S3 — `S3_ACCESS_KEY` и `S3_SECRET_KEY`
(по умолчанию `hw2-local` / `hw2-local-only`). Остановка: `docker compose down`.
Локальная проверка из корня репозитория: `sh check.sh HW2`.

### Где результат

- Входной CSV: `s3://hw2/input/sample.csv`.
- Признаки (Parquet): `s3://hw2/features/`.
- Redis: ключи `hw2:customer:<customer_id>`, значение — JSON
  `{"customer_id": ..., "order_count": 2, "total_amount": "13.000000", "average_order_amount": "6.50"}`.

Повторный запуск DAG перезаписывает Parquet и удаляет устаревшие ключи Redis.
## HW3: временная модель повторной покупки
Условие: [HW3](hw3/HW3.md), технический контракт: [TECHNICAL](hw3/TECHNICAL.md).
Каталог `hw3/` — продолжение проекта HW2 (Docker Compose): Spark строит временные примеры из полной истории
Online Retail II, Airflow запускает DAG `online_retail_training`, SeaweedFS (S3) хранит результаты, MLflow связывает
эксперименты и выбранный комплект модели. Описание решения, запуск, результаты и восстановление комплекта:
[hw3/README.md](hw3/README.md). Условия и проверки HW1 и HW2 не изменены: `sh check.sh HW1`, `sh check.sh HW2`.
