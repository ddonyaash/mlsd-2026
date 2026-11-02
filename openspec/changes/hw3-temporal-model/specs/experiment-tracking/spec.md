## ADDED Requirements

### Requirement: Эксперимент и структура runs
Все runs SHALL логироваться в эксперимент MLflow `hw3` (создаётся, если отсутствует) через `MlflowClient` с `MLFLOW_TRACKING_URI=http://mlflow:5000`. На каждое исполнение SHALL быть ровно один parent run (`mlflow.runName = hw3-<execution_id>`) и ровно один child run на каждого объявленного кандидата (`mlflow.runName = <experiment_id>`, тег `mlflow.parentRunId = <parent run id>`). Parent SHALL находиться по тегам `contract_version`, `execution_id`, `submission_sha` и `role=parent`; child — по тегам `role=child`, `parent_run_id` и `experiment_id`. Если run уже существует, он SHALL возобновляться (`update_run(status="RUNNING")`), а не создаваться заново. Каждый child SHALL завершаться `FINISHED` в `train_select`; parent SHALL завершаться `FINISHED` в `publish`.

#### Scenario: Первое исполнение
- WHEN `train_select` выполняется для нового `execution_id` с четырьмя кандидатами
- THEN в эксперименте `hw3` появляются один parent и четыре child этого исполнения, каждый child `FINISHED`

#### Scenario: Повтор стадии
- WHEN задачи того же DAG run очищены и выполнены заново
- THEN используются те же parent и child run ID, дополнительных child не появляется

### Requirement: Теги
Каждый parent и child SHALL иметь теги `contract_version`, `execution_id`, `submission_sha`, `dataset_version`, `input_sha256` (значения из запроса) и `seed="2026"`. Parent SHALL иметь `role="parent"`; после публикации — также `selected_experiment_id`, `model_id`, `result_uri` и `status="ready"`. Child SHALL иметь `role="child"`, `parent_run_id`, `mlflow.parentRunId`, `experiment_id` и `family`. Parent SHALL NOT иметь тегов `experiment_id`, `family` и `mlflow.parentRunId`.

#### Scenario: Связь child с исполнением
- WHEN проверяющий читает теги child кандидата `tree_d3_leaf50`
- THEN они содержат `experiment_id=tree_d3_leaf50`, `family=tree`, `seed=2026`, `submission_sha` принятой сдачи и `mlflow.parentRunId` parent этого исполнения

### Requirement: Параметры
Parent и каждый child SHALL иметь параметры: `contract_version`, `execution_id`, `dataset_version`, `input_sha256`, `submission_sha`, `history_days`, `horizon_days`, `observed_from`, `observed_until`, `seed`, `n_train`, `n_validation`, для каждого снимка `snapshot.<split>.as_of`, `<split>_as_of` и `window.<split>.{history_start,history_end,future_start,future_end}`, а также JSON-строки `snapshots` и `windows`. Parent SHALL дополнительно иметь `selection_rule`. Child SHALL дополнительно иметь `experiment_id`, `family`, компактные JSON-строки `config`, `resolved_params`, `preprocessing`, `estimator_params` (`sort_keys=True`, `separators=(",", ":")`), каждый ключ `estimator_params` отдельным параметром и все параметры шагов Pipeline в виде `<шаг>__<параметр>`. Параметры SHALL отправляться порциями не более 80 за вызов `log_batch` (MLflow принимает не более 100).

#### Scenario: Параметры кандидата
- WHEN проверяющий читает параметры child кандидата `tree_d3_leaf50`
- THEN среди них `max_depth=3`, `min_samples_leaf=50`, `model__random_state=2026`, `execution_id` исполнения и даты всех трёх снимков

### Requirement: Скаляры
Child SHALL логировать только определённые validation-метрики своего кандидата под именами `validation.candidate.all.log_loss`, `validation.candidate.all.roc_auc` и `validation.log_loss`, `validation.roc_auc`. Parent SHALL логировать только test-метрики под именами `test.<role>.<group>.<metric>`, где `role` ∈ {`selected`, `baseline`}, `group` ∈ {`all`, `order_count_eq_1`}, `metric` ∈ {`log_loss`, `roc_auc`}. Метрика со значением `null` SHALL NOT отправляться скаляром. Скаляры `n` и `n_positive` SHALL NOT логироваться; test-скаляры SHALL NOT логироваться в child.

#### Scenario: ROC-AUC не определён
- WHEN в группе `order_count_eq_1` на test все метки равны 1
- THEN у parent есть `test.selected.order_count_eq_1.log_loss`, но нет `test.selected.order_count_eq_1.roc_auc`

### Requirement: Артефакты MLflow
Каждый child SHALL хранить в корне артефактов ровно `config.json` (объявленная конфигурация кандидата), `validation_predictions.parquet` (строки только своего кандидата, схема и порядок как в S3) и `validation_metrics.json` в форме канонического файла — `{"contract_version", "execution_id", "records"}` — где `records` содержит **ровно одну** запись своего кандидата (таблица всех кандидатов в child недопустима). Child выбранного кандидата SHALL дополнительно хранить `bundle/` с теми же четырьмя файлами, что и `selection/bundle/`. Parent SHALL хранить `request.json`, `experiments.json`, `selected.json`, `validation_metrics.json` (таблица всех кандидатов), `test_metrics.json`, `test_predictions.parquet`, побайтно равные соответствующим файлам S3 (`input/request.json`, `selection/*`, `evaluation/*`).

#### Scenario: Форма метрик в child
- WHEN проверяющий читает `validation_metrics.json` child кандидата `constant`
- THEN в `records` одна запись с `experiment_id="constant"`, `role="candidate"`, `split="validation"`, `group="all"`, совпадающая с записью канонической таблицы

#### Scenario: Сверка с S3
- WHEN проверяющий сравнивает артефакты parent и `bundle/` выбранного child с файлами S3
- THEN хеши совпадают
