# Домашняя работа 3. Временная модель повторной покупки

Для клиента Online Retail II на дату `t` оценивается вероятность хотя бы одной положительной
покупки в следующие 30 дней; клиенты отбираются по покупкам за предыдущие 90 дней.
Проект продолжает окружение HW2: Spark строит временные примеры, Airflow запускает стадии,
SeaweedFS хранит результаты, MLflow связывает эксперименты и выбранный комплект модели.
Условие: [HW3.md](HW3.md), контракт: [TECHNICAL.md](TECHNICAL.md).

## Состав среды

`compose.yaml` (проект `hw3`, портов на хост нет, вход монтируется в `/input` только на чтение).

| Сервис | Назначение |
|---|---|
| `postgres` | метаданные Airflow |
| `airflow-init` | миграция БД, пользователь `hw3`, бакет `hw3` в S3 |
| `airflow-webserver`, `airflow-scheduler` | DAG `online_retail_training` (LocalExecutor); драйвер Spark и обучение работают в scheduler |
| `spark-master`, `spark-worker` | Spark 3.5.4 standalone, worker 2 ядра / 3 ГБ |
| `seaweedfs` | S3-хранилище (порт 8333 внутри сети) |
| `mlflow` | MLflow 2.22.0, метаданные в SQLite на volume, артефакты в `s3://hw3/mlflow-artifacts` |

Учётные данные (локальные, из контракта): Airflow `hw3` / `local-hw3-only`, S3 `local-hw3` / `local-hw3-only`.

## Структура кода

```text
hw3/
├── compose.yaml, airflow/ spark/ mlflow/ (Dockerfile, requirements)
├── airflow/dags/online_retail_training.py   # DAG: stage_input → build_examples → train_select → evaluate → publish
├── config/candidates.json                   # объявленные кандидаты
├── requirements.lock                        # точные версии окружения обучения (из собранного образа)
└── src/hw3/
    ├── common.py, windows.py                # запрос запуска, S3, окна и проверка полноты наблюдения
    ├── examples_spark.py, spark_build_examples.py   # расчёт примеров на Spark
    ├── modeling.py, frames.py, tracking.py  # конфигурации, Pipeline, метрики, правило выбора, комплект, MLflow
    ├── stage_input.py, build_examples.py, train_select.py, evaluate.py, publish.py   # стадии DAG
    └── apply_bundle.py                      # применение комплекта в отдельном процессе
```

## Запуск

Данные (канонический файл, SHA-256 проверяется скриптом):

```sh
python3 hw3/data/download.py --source \
  https://github.com/fall-out-bug/mlsd-2026-starter/releases/download/hw3-data-v1/online-retail-ii-v1.csv.gz
```

Локальная проверка контракта на публичном примере (из корня репозитория, Linux): `sh check.sh HW3`.
На macOS контроллер из стартера читает `/proc/meminfo` и падает до запуска; проверка выполнялась
запуском того же контроллера с подстановкой двух значений из `/proc`, сам checker не менялся.

Ручной запуск на своём входе (в каталоге `<input>` лежат CSV и `request.json` по разделу 3 контракта):

```sh
HW3_INPUT_DIR=<input> docker compose -f hw3/compose.yaml up -d --build --wait
docker compose -f hw3/compose.yaml exec airflow-scheduler airflow dags trigger online_retail_training \
  --run-id my_run --conf '{"request_path":"/input/request.json"}'
docker compose -f hw3/compose.yaml down -v
```

`execution_id` в запросе должен совпадать с `--run-id`. Во время работы проект не обращается в сеть:
JAR-файлы S3A и все пакеты ставятся при сборке.

## Как считаются примеры

Весь расчёт на Spark встроенными функциями (без UDF и `toPandas`), время источника не сдвигается.

- **Положительная покупка**: непустой `customer_id`, `quantity > 0`, `unit_price > 0`, номер заказа не начинается
  с `C` без учёта регистра. Описание товара не влияет, повторы строк не удаляются.
- **Окна** (полуоткрытые, календарные дни): история `[t−90, t)`, будущее `[t, t+30)`.
  Допустимый клиент — хотя бы одна положительная покупка в истории.
- **Метка**: 1, если в будущем окне есть положительная покупка; иначе 0. Если любое окно выходит за
  объявленный период наблюдения, запрос отвергается целиком (`INCOMPLETE_OBSERVATION`), готовый результат не создаётся.
- **Признаки**: `order_count` (число различных `invoice_id`), `total_amount` = Σ `quantity × unit_price`
  (`decimal(20,6)`), `average_order_amount` = `total_amount / order_count` (`decimal(20,2)`, `bround`, half even).
  В `float64` значения переводятся один раз перед обучением.
- В обучение подаются только эти три признака; ключ, дата, страна, метка и будущие события не используются.

## Кандидаты и выбор

Сравнение по **log loss на validation**; все варианты оцениваются на одних и тех же примерах, `random_state = 2026`,
один поток численных библиотек, примеры сортируются по `(as_of, customer_id)`. Обработка обучается только на train,
после выбора переобучения на train + validation нет.

| `experiment_id` | Модель и обработка | Зачем |
|---|---|---|
| `constant` | `DummyClassifier(strategy="prior", random_state=2026)`, вероятность `p_train` = 0,3241 | обязательная база сравнения |
| `logistic_scaled_c1` | `StandardScaler` → `LogisticRegression(C=1, max_iter=1000)` | линейная модель, признаки разного масштаба |
| `logistic_log1p_scaled_c1` | `log1p` → `StandardScaler` → та же регрессия | число заказов и суммы скошены вправо |
| `tree_d3_leaf50` | `DecisionTreeClassifier(max_depth=3, min_samples_leaf=50, criterion="gini", splitter="best", class_weight=None)` | умеренная сложность при ~2000 обучающих примерах; значения из допустимых в условии |

Правило равенства: значения в пределах `1e-12` от минимального считаются равными; предпочитаются константа,
затем логистическая регрессия, затем дерево, внутри семейства — меньший `experiment_id`.
Набор из четырёх кандидатов зафиксирован по validation до просмотра test-метрик (они были скрыты). До фиксации были видны только
размеры частей и доля положительных в test, не метрики. Расширять сетку на ~2000 примерах не стали: различия между
близкими настройками лежат в пределах шума, а выбор победителя из большего числа вариантов повышает риск выбрать случайного.

## Результаты локального прогона

Числа ниже получены локальным прогоном на полном файле (`online-retail-ii-v1`); сервер пересчитывает их
независимо и источником истины здесь не является.

| Часть | Дата `as_of` | Примеров | Положительных |
|---|---|---|---|
| train | 2011-06-01 | 1959 | 635 (32,4%) |
| validation | 2011-09-01 | 1923 | 728 (37,9%) |
| test | 2011-11-01 | 2461 | 1056 (42,9%) |

**Validation** (по нему выбор):

| `experiment_id` | log loss | ROC-AUC |
|---|---|---|
| `tree_d3_leaf50` | **0,5959** | 0,7053 |
| `logistic_log1p_scaled_c1` | 0,5965 | 0,7083 |
| `logistic_scaled_c1` | 0,6005 | 0,6498 |
| `constant` | 0,6699 | 0,5000 |

Выбрано `tree_d3_leaf50`. Преимущество над `log1p`-логистикой (0,0006) на 1923 примерах лежит в пределах шума:
выбор определён заданным правилом, а не доказывает превосходство дерева.

**Test** (выбранный вариант и константа на одних и тех же примерах):

| Роль | Группа | n | n_positive | log loss | ROC-AUC |
|---|---|---|---|---|---|
| выбранный | все | 2461 | 1056 | **0,6436** | 0,6769 |
| выбранный | `order_count = 1` | 1453 | 455 | 0,6488 | 0,5420 |
| константа | все | 2461 | 1056 | 0,7071 | 0,5000 |
| константа | `order_count = 1` | 1453 | 455 | **0,6219** | 0,5000 |

### Сравнение с константой и срез

- **В целом** модель лучше константы: log loss 0,6436 против 0,7071. Для масштаба: константа, равная фактической доле
  положительных в test (0,429), дала бы 0,6831. Модель лучше и её, то есть выигрыш не сводится к поправке на уровень,
  в ней есть различающая способность (ROC-AUC 0,677). Дерево по сути разбивает клиентов по числу заказов
  (порог 3,5 заказа), суммы вторичны.
- **Сдвиг во времени.** Доля положительных растёт: 32,4% → 37,9% → 42,9%. Константа `p_train` = 0,324 из-за этого
  занижает вероятность на test; это объясняет часть её проигрыша. Причину роста (вероятно, сезонность перед концом года)
  мы не проверяли.
- **На срезе `order_count = 1`** (59% test-примеров) модель хуже константы по log loss (0,6488 против 0,6219) и почти
  не различает клиентов (ROC-AUC 0,542). Причины: (1) внутри среза `order_count` одинаков, а `total_amount` и
  `average_order_amount` совпадают, остаётся один слабый признак (дерево даёт в срезе всего два разных значения
  прогноза); общий ROC-AUC держится на различии между клиентами с разным числом заказов, которого в срезе нет;
  (2) калибровка: в train в срезе повторно покупали 20,4%, дерево предсказывает около 0,21, в test реальная доля 31,3%
  (в остальной части 59,6%). Константа 0,324 случайно оказалась почти равной фактической доле среза (энтропия при 0,313
  даёт 0,6215), поэтому в срезе она выигрывает по log loss без какой-либо различающей способности.
- **Вывод.** Для клиентов с одним недавним заказом три признака почти ничего не добавляют сверх базового уровня,
  а сдвиг доли положительных между периодами сильнее различий между моделями. Результат получен на одном календарном
  разбиении без доверительных интервалов, поэтому его не стоит считать устойчивой оценкой.

## Артефакты и пути

`s3://hw3/runs/<execution_id>/`: `input/` (точная копия входа и запроса), `examples/{train,validation,test}/` + `manifest.json`,
`selection/` (`experiments.json`, `validation_predictions.parquet`, `validation_metrics.json`, `selected.json`, `bundle/`),
`evaluation/` (`test_predictions.parquet`, `test_metrics.json`), `result.json`; указатель `s3://hw3/current.json`.
MLflow, эксперимент `hw3`: parent run на исполнение, child run на кандидата (теги, параметры, метрики, прогнозы),
в child выбранного варианта лежит `bundle/`, в parent — запрос, таблицы метрик, test-прогнозы.

## Комплект модели и как его восстановить

`selection/bundle/`: `pipeline.joblib` (обученный sklearn Pipeline), `schema.json` (порядок и типы трёх признаков),
`requirements.lock`, `manifest.json` (`model_id` = SHA-256 канонического JSON списка этих трёх файлов).
Скачать: любым S3-клиентом (например, boto3; внутри сети проекта endpoint `http://seaweedfs:8333`) по пути выше либо `bundle/` из child run выбранного варианта в MLflow
(`mlflow_run_id` указан в `selected.json`). Применение (нужны только зависимости из `requirements.lock`):

```python
import json, joblib, pandas as pd
schema = json.load(open("bundle/schema.json"))
names = [f["name"] for f in schema["features"]]            # order_count, total_amount, average_order_amount
model = joblib.load("bundle/pipeline.joblib")
probability = model.predict_proba(frame[names].astype("float64"))[:, 1]   # вероятность класса 1
```

Стадия `evaluate` загружает комплект именно так, отдельным процессом без доступа к S3, MLflow и коду решения, и
дополнительно сверяет вероятности на validation с теми, что получены при выборе (допуск `1e-9`).

## Повторные запуски и отказы

Повтор стадии заменяет её результат целиком (старые части удаляются), использует те же MLflow run ID и не создаёт
дублей; новый `execution_id` создаёт новую историю и обновляет `current.json`. `result.json` и указатель пишутся
последними, при сбое новый ready не появляется. Отказы фиксируются в `runs/<id>/errors/<стадия>.json`:
`INPUT_HASH_MISMATCH`, `INVALID_REQUEST`, `INCOMPLETE_OBSERVATION`, `EMPTY_TRAIN`, `TRAIN_SINGLE_CLASS`,
`EMPTY_VALIDATION`, `INVALID_BUNDLE`.

## Зависимости

`requirements.lock` — точный список установленных пакетов образа Airflow (включая транзитивные); стадия
`train_select` сверяет его с фактическим окружением и копирует в комплект. Пересоздать после пересборки образа:

```sh
docker run --rm --entrypoint python -v "$PWD/hw3/src:/opt/hw3/src:ro" -e PYTHONPATH=/opt/hw3/src \
  hw3-airflow-scheduler -c "from hw3.modeling import freeze_requirements; print(freeze_requirements(), end='')" > hw3/requirements.lock
```

[Все домашние работы](../README.md) · [Условие](HW3.md) · [Технический контракт](TECHNICAL.md)
