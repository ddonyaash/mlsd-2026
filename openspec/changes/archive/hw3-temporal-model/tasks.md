## 1. Среда (capability runtime-environment)

- [ ] 1.1 Создать `hw3/compose.yaml` точно по `design.md`: 8 сервисов, healthcheck-и (SeaweedFS через `127.0.0.1`), именованные volumes, монтирования только на чтение, без портов на хост
- [ ] 1.2 Создать `hw3/airflow/Dockerfile` и `hw3/airflow/requirements.txt` по `design.md` (digest-ы, Java 17 из temurin, constraints Airflow, JAR S3A, `PYTHONPATH=/opt/hw3/src`)
- [ ] 1.3 Создать `hw3/spark/Dockerfile` и `hw3/spark/requirements.txt` по `design.md` (пользователь `spark`, `tini`, JAR S3A)
- [ ] 1.4 Создать `hw3/mlflow/Dockerfile` и `hw3/mlflow/requirements.txt` по `design.md` (все пины, `SQLAlchemy==2.0.55`, `alembic==1.20.1`)
- [ ] 1.5 Создать `hw3/requirements.lock` побайтно по `design.md`

## 2. Оркестрация и вход (capability run-orchestration)

- [ ] 2.1 Создать `hw3/airflow/dags/online_retail_training.py` по `design.md`
- [ ] 2.2 Создать `hw3/src/hw3/__init__.py`, `common.py` (запрос, S3-клиент с `Connection: close`, коды отказов), `windows.py`, `airflow_tasks.py`, `bootstrap.py`, `stage_input.py` по `design.md`

## 3. Примеры (capability temporal-examples)

- [ ] 3.1 Создать `hw3/src/hw3/examples_spark.py`, `spark_build_examples.py`, `build_examples.py` по `design.md` (окна, полнота наблюдения, decimal, half even, удаление `_SUCCESS`, `manifest.json`)

## 4. Модели и оценка (capability model-selection)

- [ ] 4.1 Создать `hw3/config/candidates.json` по `design.md` (ровно четыре кандидата)
- [ ] 4.2 Создать `hw3/src/hw3/modeling.py` и `frames.py` по `design.md` (проверка конфигураций, `random_state=2026` у всех поддерживающих шагов, метрики, правило выбора, комплект, `model_id`)
- [ ] 4.3 Создать `hw3/src/hw3/train_select.py`, `apply_bundle.py`, `evaluate.py` по `design.md`

## 5. MLflow и публикация (capabilities experiment-tracking, result-publication)

- [ ] 5.1 Создать `hw3/src/hw3/tracking.py` по `design.md` (parent/child по тегам, возобновление run, параметры порциями)
- [ ] 5.2 Убедиться по коду `train_select.py`/`evaluate.py`, что child хранит `validation_metrics.json` с одной записью своего кандидата, parent — только test-скаляры, test-скаляров в child нет
- [ ] 5.3 Создать `hw3/src/hw3/publish.py` по `design.md` (проверки, теги, `result.json`, `current.json` последним)

## 6. Документация и самопроверка

- [ ] 6.1 Написать `hw3/README.md`: состав сервисов, запуск (`HW3_INPUT_DIR=<каталог> docker compose -f hw3/compose.yaml up -d --build --wait`, запуск DAG с `request_path`), раскладка S3, MLflow, восстановление комплекта
- [ ] 6.2 Сверить, что в `hw3/` ровно файлы из раздела «Файлы проекта» `design.md` (плюс README), содержимое побайтно совпадает, нет TODO и заглушек; все `.py` проходят `ast.parse`
