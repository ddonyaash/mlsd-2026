## ADDED Requirements

### Requirement: Объявленные кандидаты
Файл `hw3/config/candidates.json` (смонтирован в `/opt/hw3/config/candidates.json`) SHALL содержать ровно четыре кандидата в таком порядке: `constant` (family `constant`, `preprocessing=[]`, `estimator_params={}`); `logistic_scaled_c1` (family `logistic`, шаг `scale` = `sklearn.preprocessing.StandardScaler` без параметров, `{"C": 1.0, "max_iter": 1000}`); `logistic_log1p_scaled_c1` (family `logistic`, шаги `log1p` = `sklearn.preprocessing.FunctionTransformer` с `{"func": "numpy.log1p"}` и `scale` = `StandardScaler`, `{"C": 1.0, "max_iter": 1000}`); `tree_d3_leaf50` (family `tree`, `preprocessing=[]`, `{"max_depth": 3, "min_samples_leaf": 50}`). Загрузка SHALL отвергать конфигурацию, если у кандидата не ровно поля `experiment_id`, `family`, `preprocessing`, `estimator_params`; `experiment_id` не из `[A-Za-z0-9_.-]{1,64}` или повторяется; нет ровно одной константы с id `constant` и хотя бы по одному `logistic` и `tree`; шаг предобработки не из `StandardScaler`, `MinMaxScaler`, `MaxAbsScaler`, `RobustScaler`, `FunctionTransformer` или назван `model`; у `FunctionTransformer` иной `func`, чем `null` или `numpy.log1p`; `random_state` отличен от 2026; `class_weight` не `null`; у дерева `max_depth` не из {2,3,4,5}, `min_samples_leaf` не из {20,50,100}, `criterion` не `gini` или `splitter` не `best`.

#### Scenario: Недопустимое дерево
- WHEN у дерева `max_depth = 6`
- THEN `train_select` завершается ошибкой конфигурации и ничего не публикует

### Requirement: Построение Pipeline
Каждый кандидат SHALL собираться в sklearn `Pipeline` из шагов предобработки (имена из конфигурации) и финального шага `model`: `DummyClassifier(strategy="prior")` для константы, `LogisticRegression(**estimator_params)` для логистики, `DecisionTreeClassifier(**estimator_params)` для дерева. У каждого шага, который поддерживает параметр `random_state`, включая `DummyClassifier`, SHALL выставляться `random_state=2026`. `resolved_params` кандидата SHALL иметь вид `{"pipeline": [{"name", "class", "params"}, ...]}`, где `class` = `type(step).__module__ + "." + type(step).__name__`, а `params` = все `step.get_params(deep=False)` в JSON (кортежи — массивы, `numpy.log1p` — строка `"numpy.log1p"`).

#### Scenario: random_state константы
- WHEN строится Pipeline кандидата `constant`
- THEN в его `resolved_params` у шага `model` стоит `"random_state": 2026`

### Requirement: Обучение и данные
`train_select` SHALL читать только `examples/train` и `examples/validation` (Parquet из S3) и `candidates.json`; test и сырой журнал SHALL NOT читаться. Строки SHALL сортироваться по `(as_of, customer_id)`; признаки `order_count`, `total_amount`, `average_order_amount` SHALL переводиться в `float64` ровно один раз и подаваться DataFrame-ом с этими именами столбцов в этом порядке. Пустой или отсутствующий train SHALL давать `EMPTY_TRAIN`, train с одним классом — `TRAIN_SINGLE_CLASS`, пустой или отсутствующий validation — `EMPTY_VALIDATION`. Каждый кандидат обучается только на train при одном потоке численных библиотек; переобучения после выбора SHALL NOT быть. `p_train` = доля единиц в train.

#### Scenario: Один класс в train
- WHEN все метки train равны 0
- THEN стадия отвергает запуск кодом `TRAIN_SINGLE_CLASS`

### Requirement: Метрики
Log loss SHALL вычисляться как среднее `−[y·ln p + (1−y)·ln(1−p)]` с обрезкой `p` в `[1e−12, 1 − 1e−12]` только при вычислении; ROC-AUC — по исходным вероятностям с половинным вкладом равных значений (`sklearn.metrics.roc_auc_score`). Запись метрик SHALL содержать поля `experiment_id`, `role`, `split`, `group`, `n`, `n_positive`, `log_loss`, `roc_auc`, `log_loss_reason`, `roc_auc_reason`. Для пустой группы `n=0`, `n_positive=0`, обе метрики `null` и обе причины `empty_group`; для группы с одним классом `roc_auc=null` и `roc_auc_reason="single_class"`; иначе причины `null`.

#### Scenario: Константа
- WHEN считаются метрики константного прогноза при обоих классах
- THEN `roc_auc = 0.5`

### Requirement: Правило выбора
Выбранным SHALL быть кандидат с минимальным validation log loss; значения, отличающиеся от минимума не более чем на `1e-12`, считаются равными, и среди них выбирается по порядку family `constant` < `logistic` < `tree`, затем по меньшему `experiment_id`. Правило записывается как `validation_log_loss_v1`; test в выборе не участвует.

#### Scenario: Ничья константы и дерева
- WHEN у дерева и константы одинаковый validation log loss
- THEN выбирается `constant`

### Requirement: Артефакты выбора
`train_select` SHALL удалить префикс `runs/<id>/selection/` и записать: `experiments.json` (`contract_version`, `execution_id`, `submission_sha`, `dataset_version`, `input_sha256`, `candidates` — для каждого `experiment_id`, `family`, `config`, `resolved_params`, `mlflow_run_id` его child-run, `status: "FINISHED"`); `validation_predictions.parquet` (столбцы `experiment_id` string, `customer_id` string, `as_of` string, `split` string, `label` int64, `probability` float64, `in_slice` bool = `order_count == 1`; по строке на кандидата и validation-пример); `validation_metrics.json` (`contract_version`, `execution_id`, `records` — по записи на кандидата: `role="candidate"`, `split="validation"`, `group="all"`); `selected.json` (`contract_version`, `execution_id`, `submission_sha`, `dataset_version`, `input_sha256`, `experiment_id`, `family`, `mlflow_run_id`, `validation_log_loss`, `p_train`, `model_id`, `selection_rule`). Все JSON SHALL сериализоваться как `json.dumps(obj, sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2) + "\n"`.

#### Scenario: Пересчёт выбора
- WHEN проверяющий пересчитывает log loss по `validation_predictions.parquet` и применяет правило выбора
- THEN получаются те же метрики (допуск `1e-9`) и тот же `experiment_id`, что в `selected.json`

### Requirement: Комплект модели
Для выбранного кандидата SHALL создаваться `selection/bundle/` из четырёх файлов: `pipeline.joblib` (`joblib.dump` обученного Pipeline), `schema.json` (`{"schema_version": "hw3-features-v1", "features": [{"name","source_type","model_type":"float64"} для order_count/int64, total_amount/decimal(20,6), average_order_amount/decimal(20,2)], "positive_class": 1}`), `requirements.lock` (побайтная копия `/opt/hw3/requirements.lock` после проверки соответствия окружению) и `manifest.json` (`contract_version`, `model_id`, `family`, `files` — `{path, sha256}` ровно для `pipeline.joblib`, `requirements.lock`, `schema.json`). `model_id` SHALL быть SHA-256 от `json.dumps(files_sorted_by_path, sort_keys=True, separators=(",", ":"), ensure_ascii=True)`.

#### Scenario: Изменение файла комплекта
- WHEN меняется любой из трёх файлов комплекта
- THEN меняется `model_id`

### Requirement: Итоговая оценка
`evaluate` SHALL прочитать `selection/selected.json` и `selection/bundle/`, сверить хеши файлов с `manifest.json` и `model_id` с `selected.json` (иначе `INVALID_BUNDLE`), применить комплект в отдельном процессе `apply_bundle.py` (только joblib, pandas, pyarrow; без S3, MLflow и пакета `hw3`; вход — Parquet трёх float64-признаков в порядке `schema.json`) сначала к validation (расхождение с сохранёнными вероятностями выбранного кандидата больше `1e-9` даёт `INVALID_BUNDLE`), затем к test. Константа на test SHALL давать `p_train` для каждого примера. SHALL удаляться префикс `runs/<id>/evaluation/` и записываться `test_predictions.parquet` (схема как у validation; строки выбранного кандидата и, если выбрана не константа, строки `constant`) и `test_metrics.json` с четырьмя записями: роли `selected` (experiment_id выбранного) и `baseline` (experiment_id `constant`), каждая для групп `all` и `order_count_eq_1`, `split="test"`. Пустой или отсутствующий test допустим и даёт четыре записи с `n=0`. `selection/` при этом SHALL NOT изменяться.

#### Scenario: Выбрано дерево
- WHEN выбран `tree_d3_leaf50`
- THEN `test_predictions.parquet` содержит строки `tree_d3_leaf50` и `constant` на одних и тех же ключах, у `constant` вероятность равна `p_train`

#### Scenario: Пустой test
- WHEN часть test пуста
- THEN `test_metrics.json` содержит четыре записи с `n=0`, обе метрики `null`, причины `empty_group`
