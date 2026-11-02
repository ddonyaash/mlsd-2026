## ADDED Requirements

### Requirement: Состав Compose-проекта
Проект SHALL описываться одним файлом `hw3/compose.yaml` с `name: hw3` и ровно восемью сервисами: `postgres`, `seaweedfs`, `mlflow`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`. Все сервисы SHALL работать в стандартной сети `default` проекта и обращаться друг к другу по именам сервисов. Проект SHALL NOT публиковать порты на хост (`ports` отсутствует у всех сервисов), SHALL NOT задавать `container_name`, `profiles`, `privileged`, устройства, сокет Docker, пространства имён хоста, внешние сети и внешние volumes. Постоянные данные SHALL храниться в именованных volumes проекта `postgres-data`, `airflow-logs`, `seaweedfs-data`, `mlflow-data`. Сервисы `airflow-init`, `airflow-webserver`, `airflow-scheduler` SHALL собираться из `hw3/airflow` (`build: ./airflow`), `spark-master` и `spark-worker` — из `hw3/spark`, `mlflow` — из `hw3/mlflow`; `postgres` и `seaweedfs` используют внешние образы по digest. Точное содержимое `compose.yaml` задано в `design.md`.

#### Scenario: Проверка границ Compose
- WHEN checker выполняет `docker compose config` с собственным `--project-name` и переменной `HW3_INPUT_DIR`
- THEN в конфигурации ровно восемь обязательных сервисов, ни у одного нет `ports`, все bind mount-ы лежат внутри `hw3/` и подключены только на чтение

#### Scenario: Имена ресурсов
- WHEN проект запускается под произвольным именем проекта
- THEN volumes и сеть получают имена из этого имени проекта, так как в файле нет фиксированных имён ресурсов

### Requirement: Версии и закрепление образов
Проект SHALL использовать Python 3.12, Java 17, Airflow 2.10.5, PySpark 3.5.4, MLflow 2.22.0, SeaweedFS 4.48, PostgreSQL 16.6. Каждая строка `FROM` и каждый внешний `image:` SHALL быть закреплены digest-ом: `apache/airflow:2.10.5-python3.12@sha256:6499a680a93463846d3a6be980e85d601dc97b0d81e82eed9ef5e5cb9da31b79`, `eclipse-temurin:17-jre-jammy@sha256:8993f1aed8b25fcea7a7047a7949c1866fa558fc6830d938c22c4f13b26be9d7`, `python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3`, `postgres:16.6-bookworm@sha256:557fea37a744d5f4c8faab304b0a90858b53ab119735a88c131fd19dab802f36`, `chrislusf/seaweedfs:4.48@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d`. Python-пакеты расчёта SHALL быть закреплены точно: `apache-airflow==2.10.5`, `pyspark==3.5.4`, `mlflow==2.22.0`, `scikit-learn==1.5.2`, `numpy==1.26.4`, `scipy==1.14.1`, `pandas==2.1.4`, `pyarrow==19.0.0`, `joblib==1.4.2`, `boto3==1.36.3`. Образ Airflow SHALL ставить их из `airflow/requirements.txt` с официальными constraints `https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt`.

#### Scenario: Сверка версий в работающем scheduler
- WHEN checker выполняет в контейнере `airflow-scheduler` запрос версий десяти пакетов
- THEN каждая версия равна закреплённой выше

### Requirement: Сборка без BuildKit
Dockerfile-ы SHALL собираться классическим builder-ом Docker (`DOCKER_BUILDKIT=0`): в них SHALL NOT использоваться heredoc (`RUN <<`), `RUN --mount`, `COPY --link` и директива `syntax`. Образ Airflow SHALL копировать JRE из стадии `eclipse-temurin` в `/opt/java/openjdk`, задавать `JAVA_HOME`, `SPARK_HOME` (каталог пакета pyspark в `site-packages`), `PYSPARK_PYTHON=python3` и `PYTHONPATH=/opt/hw3/src`. Образы Airflow и Spark SHALL при сборке скачивать в `$SPARK_HOME/jars` файлы `hadoop-aws-3.3.4.jar` и `aws-java-sdk-bundle-1.12.262.jar` из Maven Central и проверять, что они непусты. Во время расчёта сеть недоступна, поэтому все библиотеки и JAR SHALL находиться в образах.

#### Scenario: Классическая сборка
- WHEN checker собирает образы `hw3/airflow`, `hw3/spark`, `hw3/mlflow` с выключенным BuildKit
- THEN сборка завершается успешно, а в образах Airflow и Spark есть оба JAR S3A

### Requirement: Healthcheck-и
Каждый долгоживущий сервис SHALL иметь включённый healthcheck, который обращается к адресу, реально обслуживаемому образом: `postgres` — `pg_isready -U airflow -d airflow`; `seaweedfs` — `wget -S -O /dev/null http://127.0.0.1:8333/ 2>&1 | grep -q 'HTTP/'` (именно `127.0.0.1`, а не `localhost`, иначе busybox `wget` идёт на `::1`, где S3-порт не слушается); `mlflow` — Python `urllib.request.urlopen('http://127.0.0.1:5000/health')`; `airflow-webserver` — `curl --fail http://127.0.0.1:8080/health`; `airflow-scheduler` — `curl --fail http://127.0.0.1:8974/health` при `AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK=true`; `spark-master` — Python `urlopen('http://127.0.0.1:8080/json/')`; `spark-worker` — Python-проверка, что JSON `http://spark-master:8080/json/` содержит хотя бы одного worker в состоянии `ALIVE`. `airflow-init` SHALL завершаться кодом 0, а `airflow-webserver` и `airflow-scheduler` SHALL зависеть от него с `condition: service_completed_successfully`. `airflow-scheduler` SHALL дополнительно ждать healthy `postgres`, `seaweedfs`, `mlflow`, `spark-worker`.

#### Scenario: Готовность среды
- WHEN выполняется `docker compose up -d` и наблюдатель ждёт готовности
- THEN все долгоживущие сервисы становятся healthy, `airflow-init` завершается со статусом 0, а API Airflow, S3, MLflow `/health` и Spark master с живым worker отвечают

### Requirement: Конфигурация Airflow
Сервисы Airflow SHALL использовать `LocalExecutor` и метаданные в PostgreSQL (`postgresql+psycopg2://airflow:airflow@postgres/airflow`), `AIRFLOW__CORE__LOAD_EXAMPLES=false`, `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=false`, `AIRFLOW__CORE__PARALLELISM=2`, `AIRFLOW__WEBSERVER__WORKERS=1`, аутентификацию API `airflow.api.auth.backend.basic_auth,airflow.api.auth.backend.session` и одинаковый `AIRFLOW__WEBSERVER__SECRET_KEY`. `airflow-init` SHALL выполнить `airflow db migrate`, создать пользователя `hw3` с паролем `local-hw3-only` и ролью `Admin` (ошибка «уже существует» игнорируется) и запустить `python -m hw3.bootstrap`, который идемпотентно создаёт бакет `hw3`. Сервисы Airflow SHALL получать окружение: `S3_ENDPOINT=http://seaweedfs:8333`, `S3_ACCESS_KEY=local-hw3`, `S3_SECRET_KEY=local-hw3-only`, те же ключи как `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`, `AWS_DEFAULT_REGION=us-east-1`, `MLFLOW_TRACKING_URI=http://mlflow:5000`, `SPARK_MASTER_URL=spark://spark-master:7077`, `SPARK_DRIVER_HOST=airflow-scheduler`, `OMP_NUM_THREADS=OPENBLAS_NUM_THREADS=MKL_NUM_THREADS=1`.

#### Scenario: Вход в API
- WHEN наблюдатель обращается к `http://airflow-webserver:8080/api/v1` с Basic-аутентификацией `hw3` / `local-hw3-only`
- THEN API отвечает, DAG `online_retail_training` не на паузе и импортирован без ошибок

### Requirement: Монтирования
Сервисы Airflow SHALL монтировать только на чтение: `./airflow/dags` → `/opt/airflow/dags`, `./src` → `/opt/hw3/src`, `./config` → `/opt/hw3/config`, `./requirements.lock` → `/opt/hw3/requirements.lock`, `${HW3_INPUT_DIR:-./data}` → `/input`; журналы — в volume `airflow-logs` → `/opt/airflow/logs`. `spark-worker` SHALL монтировать `${HW3_INPUT_DIR:-./data}` → `/input` только на чтение. Код SHALL читать вход только из `/input`.

#### Scenario: Вход от checker
- WHEN checker задаёт `HW3_INPUT_DIR` с файлами запроса и CSV
- THEN они видны в scheduler и worker как `/input/...`, и ни один сервис не может их изменить

### Requirement: Spark standalone
`spark-master` SHALL запускаться `spark-class org.apache.spark.deploy.master.Master --host spark-master --port 7077 --webui-port 8080`, `spark-worker` — `spark-class org.apache.spark.deploy.worker.Worker --cores 2 --memory 3g --work-dir /opt/spark-work spark://spark-master:7077`, оба через `tini` от пользователя `spark` (uid 1000) в образе `hw3/spark` на базе `python:3.12-slim-bookworm` с JRE 17 и `pyspark==3.5.4`. Память демонов SHALL задаваться `SPARK_DAEMON_MEMORY=512m` и SHALL NOT задаваться через `-Xmx` в `SPARK_MASTER_OPTS`/`SPARK_WORKER_OPTS` (Spark это запрещает и master падает при старте).

#### Scenario: Регистрация worker
- WHEN оба сервиса Spark запущены
- THEN JSON master на порту 8080 показывает одного worker в состоянии `ALIVE` с двумя ядрами

### Requirement: Сервер MLflow
Сервис `mlflow` SHALL собираться из `hw3/mlflow` на базе `python:3.12-slim-bookworm` с полностью закреплёнными зависимостями `mlflow/requirements.txt` (в том числе `mlflow==2.22.0`, `boto3==1.36.3`, `SQLAlchemy==2.0.55`, `alembic==1.20.1`) и запускаться командой `mlflow server --host 0.0.0.0 --port 5000 --workers 2 --backend-store-uri sqlite:////mlflow-data/mlflow.db --artifacts-destination s3://hw3/mlflow-artifacts --serve-artifacts` с volume `mlflow-data` в `/mlflow-data` и окружением `MLFLOW_S3_ENDPOINT_URL=http://seaweedfs:8333` и ключами S3. SQLAlchemy SHALL быть ветки 2.0: с 2.1 MLflow 2.22.0 падает при инициализации хранилища.

#### Scenario: Сохранность после пересоздания хранилищ
- WHEN checker пересоздаёт контейнеры `seaweedfs` и `mlflow` с сохранением volumes
- THEN прежние runs, теги, метрики и артефакты MLflow и объекты S3 по-прежнему читаются

### Requirement: Зафиксированное окружение обучения
Файл `hw3/requirements.lock` SHALL содержать точный список пакетов образа Airflow (строки `Name==version`, отсортированные по нормализованному имени), включая транзитивные; его содержимое задано в `design.md`. Стадия `train_select` SHALL проверять, что версии `scikit-learn`, `numpy`, `pandas`, `scipy`, `pyarrow`, `joblib`, `mlflow`, `boto3` в этом файле совпадают с установленными, и при расхождении SHALL завершаться ошибкой, не публикуя результат.

#### Scenario: Lock не соответствует окружению
- WHEN в `requirements.lock` указана версия `scikit-learn`, отличная от установленной
- THEN `train_select` завершается ошибкой с указанием пакета и обеих версий
