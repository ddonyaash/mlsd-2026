# Tasks

- [x] Описать сервисы Compose с healthcheck и закреплёнными по digest образами
- [x] Собрать образы Airflow и Spark (Java 17, Python 3.12, pyspark 3.5.4, S3A-коннектор)
- [x] Реализовать задачи `get_dataset` и `put_dataset` (CSV → `s3://hw2/input/sample.csv`)
- [x] Реализовать Spark-расчёт признаков без `toPandas` и без float/double для денег
- [x] Сохранять Parquet в `s3://hw2/features/` с перезаписью
- [x] Реализовать `load_features`: Parquet → Redis, удаление устаревших ключей
- [x] Проверить повторный запуск DAG (суммы не накапливаются)
- [x] Пройти локальную проверку `sh check.sh HW2`
- [x] Обновить корневой README
- [x] Отправить коммитом `MLSD-HW: HW2`
