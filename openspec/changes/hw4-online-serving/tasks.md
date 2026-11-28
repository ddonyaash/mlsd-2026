# Задачи HW4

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
