## Why

Для HW4 нужен воспроизводимый прогноз вероятности того, что клиент Online Retail II совершит хотя бы одну
положительную покупку в ближайшие 30 дней, и комплект модели, который применяется без обучающих данных.
Прогноз должен строиться только по прошлому: признаки, состав клиентов, обработка и выбор модели не зависят от
будущих покупок и от test. Решение должно собираться и проходить закрытую проверку HW3 без ручной настройки:
один `docker compose up`, запуск DAG через API Airflow, проверка артефактов в S3 и MLflow.

## What Changes

- Новый проект `hw3/` на Docker Compose (продолжение HW2): PostgreSQL, Airflow 2.10.5 (init, webserver, scheduler),
  Spark 3.5.4 standalone (master, worker), SeaweedFS 4.48 (S3), MLflow 2.22.0. Образы закреплены digest-ами,
  портов на хост нет, вход подключается только на чтение в `/input` через `HW3_INPUT_DIR`.
- DAG `online_retail_training`: `stage_input → build_examples → train_select → evaluate → publish`, запуск через
  API Airflow с `conf={"request_path": "/input/<запрос>.json"}` и `dag_run_id = execution_id`.
- Spark-приложение `online_retail_training` строит примеры `(customer_id, as_of)` для снимков train/validation/test:
  признаки по истории `[t−90, t)` в точной десятичной арифметике, метка по будущему `[t, t+30)`.
- Сравниваются константа `p_train`, две логистические регрессии и дерево; выбор по validation log loss
  с правилом равенства; выбранный вариант и константа оцениваются на test в целом и на срезе `order_count = 1`.
- Комплект модели (Pipeline, схема, lock, манифест с `model_id`) загружается и применяется в отдельном процессе.
- MLflow: эксперимент `hw3`, один parent на исполнение, child на кандидата, теги, параметры, скаляры и артефакты
  строго заданной формы; публикация `result.json` и указателя `current.json` последним.
- Повтор задач заменяет результаты и переиспользует MLflow run ID; отвергнутый запуск ничего не публикует.

Точное содержимое всех файлов проекта — в `design.md` (эталон, прошедший проверку); требования и сценарии —
в `specs/`.

## Capabilities

### New Capabilities
- `runtime-environment`: состав Compose, образы и версии, сборка без BuildKit, healthcheck-и, Airflow, Spark, MLflow, монтирования, lock.
- `run-orchestration`: DAG, запрос запуска, раскладка S3, `stage_input`, коды отказов, повтор и новые исполнения.
- `temporal-examples`: Spark-приложение, чтение истории, положительные покупки, окна и полнота наблюдения, признаки, метки, таблицы примеров.
- `model-selection`: кандидаты, Pipeline и `resolved_params`, обучение, метрики, правило выбора, артефакты выбора, комплект, итоговая оценка.
- `experiment-tracking`: структура runs MLflow, теги, параметры, скаляры, артефакты.
- `result-publication`: проверка согласованности, порядок публикации, `result.json` и `current.json`.

## Impact

- Новые файлы: `hw3/compose.yaml`, `hw3/airflow/{Dockerfile,requirements.txt,dags/online_retail_training.py}`,
  `hw3/spark/{Dockerfile,requirements.txt}`, `hw3/mlflow/{Dockerfile,requirements.txt}`, `hw3/config/candidates.json`,
  `hw3/requirements.lock`, `hw3/src/hw3/*.py` (16 модулей), `hw3/README.md`.
- Данные курса не создаются и не изменяются: вход предоставляет checker через `HW3_INPUT_DIR`.
- HW1 и HW2 не затрагиваются; пакет HW2 перенесён в `openspec/changes/archive/`.

## Non-goals

- HTTP-сервис инференса, очереди, развёртывание, Model Registry (это HW4).
- Подбор гиперпараметров сверх объявленных кандидатов, кросс-валидация, доверительные интервалы.
- Переобучение на train + validation после выбора.
- Продакшн-настройки безопасности: учётные данные фиксированы контрактом для локального запуска.
