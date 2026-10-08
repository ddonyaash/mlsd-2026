# Proposal: HW2 — подготовка клиентских признаков

## Зачем

Для следующих этапов курса нужны признаки по клиентам (число заказов, сумма покупок,
средний чек), посчитанные воспроизводимо и доступные и для пакетной обработки (S3, Parquet),
и для онлайн-чтения (Redis). Пайплайн должен запускаться одной командой через Docker Compose.

## Что меняется

- В `hw2/` добавлен проект Docker Compose: PostgreSQL, Airflow (webserver, scheduler),
  Spark standalone (master, worker), SeaweedFS (S3), Redis.
- DAG `online_retail_features`: `get_dataset` → `put_dataset` → `features_engineering` → `load_features`.
- Spark-программа считает `order_count`, `total_amount` (decimal(20,6)) и
  `average_order_amount` (decimal(20,2), округление half even) для каждого клиента.
- Признаки сохраняются в Parquet в `s3://hw2/features/` и в Redis по ключам `hw2:customer:<id>`.
- Описание HW1 сохранено, HW1-пакет перенесён в `openspec/changes/archive/`.

## Что не входит

- Обучение моделей и использование признаков.
- Расписание запусков (DAG запускается вручную), потоковая обработка.
- Продакшн-настройки безопасности: пароли и ключи рассчитаны на локальный запуск.
