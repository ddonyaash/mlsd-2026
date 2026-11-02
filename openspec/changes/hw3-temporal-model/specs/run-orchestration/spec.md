## ADDED Requirements

### Requirement: DAG online_retail_training
Проект SHALL содержать DAG `online_retail_training` (`hw3/airflow/dags/online_retail_training.py`) с `schedule=None`, `catchup=False`, `max_active_runs=1`, `start_date=2026-01-01`, `default_args={"retries": 0}` и ровно пятью задачами `PythonOperator` в порядке `stage_input → build_examples → train_select → evaluate → publish`. Каждая задача SHALL вызывать `hw3.airflow_tasks.run_stage` с `op_kwargs={"stage": <имя задачи>}`; модуль DAG SHALL импортировать только лёгкие зависимости, тяжёлые библиотеки загружаются внутри стадий. Ошибка любой стадии SHALL переводить DAG run в `failed`.

#### Scenario: Запуск исполнения
- WHEN наблюдатель создаёт DAG run через `POST /api/v1/dags/online_retail_training/dagRuns` с `dag_run_id=<execution_id>` и `conf={"request_path": "/input/<имя>.json"}`
- THEN пять задач выполняются строго по порядку, и DAG run получает `success`

#### Scenario: Сбой стадии
- WHEN любая стадия завершается исключением
- THEN её задача `failed`, последующие `upstream_failed`, DAG run `failed`

### Requirement: Запрос запуска
Каждая стадия SHALL читать запрос по пути `conf["request_path"]`, который SHALL указывать на файл внутри `/input`. Запрос — JSON-объект с полями `contract_version` (ровно `hw3-temporal-v1`), `execution_id` (`[A-Za-z0-9_-]{1,64}`), `submission_sha` (40 или 64 hex-символа), `dataset_version` (непустая строка), `input_path` (путь CSV относительно `/input`, не выходящий за его пределы), `input_sha256` (64 hex-символа), `observed_from`, `observed_until` (строки `YYYY-MM-DDTHH:MM:SS`, `observed_from < observed_until`), `history_days`, `horizon_days` (положительные целые, в курсе 90 и 30), `snapshots` (непустой список объектов `{"as_of": "YYYY-MM-DDTHH:MM:SS", "split": "train"|"validation"|"test"}` без повторов split). `execution_id` SHALL совпадать с `dag_run_id`. Нарушение любого правила SHALL давать отказ `INVALID_REQUEST`. Метаданные запуска SHALL передаваться коду стадии через переменные `HW3_EXECUTION_ID`, `HW3_SUBMISSION_SHA`, `HW3_DATASET_VERSION`, `HW3_INPUT_SHA256`, `MLFLOW_TRACKING_URI`.

#### Scenario: Несовпадение execution_id
- WHEN `execution_id` в запросе отличается от `dag_run_id`
- THEN стадия отвергает запрос с кодом `INVALID_REQUEST`

#### Scenario: Путь вне /input
- WHEN `request_path` или `input_path` указывает за пределы `/input`
- THEN стадия отвергает запрос с кодом `INVALID_REQUEST`

### Requirement: Раскладка S3
Все результаты SHALL храниться в бакете `hw3` (SeaweedFS, path-style адресация, регион `us-east-1`) по путям: `runs/<execution_id>/input/{input.csv.gz,request.json}`, `runs/<execution_id>/examples/{train,validation,test}/*.parquet` и `runs/<execution_id>/examples/manifest.json`, `runs/<execution_id>/selection/{experiments.json,validation_predictions.parquet,validation_metrics.json,selected.json}`, `runs/<execution_id>/selection/bundle/{manifest.json,schema.json,requirements.lock,pipeline.joblib}`, `runs/<execution_id>/evaluation/{test_predictions.parquet,test_metrics.json}`, `runs/<execution_id>/result.json` и указатель `current.json` в корне бакета. Ключей, оканчивающихся на `/`, и файлов `_SUCCESS` в результате SHALL NOT быть. Клиент boto3 SHALL создаваться с `request_checksum_calculation="when_required"`, `response_checksum_validation="when_required"` и SHALL добавлять заголовок `Connection: close` к каждому `PutObject` (SeaweedFS подвешивает следующий запрос на том же соединении после PUT с пустым телом).

#### Scenario: Состав готового результата
- WHEN исполнение успешно завершено
- THEN под `runs/<execution_id>/` лежат ровно файлы перечисленной раскладки, и каждый из них перечислен в `result.json`

### Requirement: Стадия stage_input
`stage_input` SHALL вычислить SHA-256 файла `/input/<input_path>` и при несовпадении с `input_sha256` отвергнуть запуск с кодом `INPUT_HASH_MISMATCH`. При совпадении SHALL удалить прежние `runs/<id>/errors/`, `runs/<id>/input/` и `runs/<id>/result.json` этого исполнения, затем записать байт-в-байт копию CSV в `runs/<id>/input/input.csv.gz` и исходные байты запроса в `runs/<id>/input/request.json` и проверить размер копии.

#### Scenario: Подменённый вход
- WHEN SHA-256 входного файла не совпадает с `input_sha256`
- THEN стадия завершается отказом `INPUT_HASH_MISMATCH`, а в `runs/<id>/errors/stage_input.json` записаны `error_code` и `message`

#### Scenario: Копия входа
- WHEN хеш совпадает
- THEN `runs/<id>/input/input.csv.gz` побайтно равен входному файлу, а `runs/<id>/input/request.json` — исходному запросу

### Requirement: Отказы и коды ошибок
Ожидаемые отказы SHALL оформляться исключением `StageError(code, message)` и записью `runs/<execution_id>/errors/<stage>.json` с полями `contract_version`, `execution_id`, `stage`, `error_code`, `message`; затем задача SHALL завершаться `AirflowFailException`. Используются коды: `INPUT_HASH_MISMATCH`, `INVALID_REQUEST`, `INCOMPLETE_OBSERVATION`, `EMPTY_TRAIN`, `TRAIN_SINGLE_CLASS`, `EMPTY_VALIDATION`, `INVALID_BUNDLE`. Отвергнутый запуск SHALL NOT создавать `result.json` и SHALL NOT изменять `current.json`.

#### Scenario: Неполное наблюдение
- WHEN `observed_until` равен дате test-снимка, и будущее окно test выходит за период наблюдения
- THEN `build_examples` завершается отказом `INCOMPLETE_OBSERVATION`, `result.json` этого исполнения не появляется, `current.json` прежний

### Requirement: Повтор и новые исполнения
Повтор задач того же DAG run (очистка task instances) SHALL переиспользовать тот же `execution_id` и те же MLflow run ID, заменять результаты каждой стадии целиком (стадия сначала удаляет свой префикс) и SHALL NOT оставлять старые part-файлы, дубли runs или устаревший `result.json`. Новый `execution_id` SHALL создавать новый префикс S3 и новые MLflow runs, после успешной публикации указатель `current.json` SHALL вести на новое исполнение, а результаты прежних исполнений SHALL оставаться читаемыми.

#### Scenario: Подложенный хвост
- WHEN после успешного исполнения в `runs/<id>/examples/train/` подложен лишний `stale-part.parquet` и задачи DAG run очищены
- THEN после повтора лишнего файла нет, MLflow run ID те же, проверка артефактов проходит

#### Scenario: Второе исполнение
- WHEN тот же запрос запускается с другим `execution_id`
- THEN появляется новый `runs/<новый id>/`, `current.json` указывает на него, а первое исполнение остаётся читаемым
