## ADDED Requirements

### Requirement: Spark-приложение build_examples
Стадия `build_examples` SHALL сначала построить окна всех снимков и проверить полноту наблюдения, затем удалить префикс `runs/<id>/examples/` и запустить из контейнера scheduler `spark-submit --master spark://spark-master:7077 --name online_retail_training --driver-memory 1g --executor-memory 1g --total-executor-cores 2 --conf spark.driver.host=airflow-scheduler --conf spark.driver.bindAddress=0.0.0.0` со скриптом `/opt/hw3/src/hw3/spark_build_examples.py`. Скрипт SHALL читать `s3a://hw3/runs/<id>/input/input.csv.gz`, писать в `s3a://hw3/runs/<id>/examples` и завершать сессию `spark.stop()`, чтобы каждое исполнение создавало новое завершённое Spark-приложение `online_retail_training`. Сессия SHALL использовать `spark.sql.session.timeZone=UTC`, `spark.sql.shuffle.partitions=4`, `spark.ui.enabled=false`, S3A с `fs.s3a.endpoint=http://seaweedfs:8333`, `fs.s3a.path.style.access=true`, `fs.s3a.connection.ssl.enabled=false`, `SimpleAWSCredentialsProvider` с ключами `local-hw3`/`local-hw3-only`, `fs.s3a.directory.marker.retention=delete` и `mapreduce.fileoutputcommitter.algorithm.version=2`. Весь расчёт SHALL выполняться встроенными функциями Spark, без UDF и без `toPandas`.

#### Scenario: Новое приложение на каждое исполнение
- WHEN DAG run выполняет `build_examples`
- THEN в списке завершённых приложений Spark master появляется новое `online_retail_training`, а вывод `spark-submit` попадает в журнал задачи

### Requirement: Чтение истории
CSV SHALL читаться с заголовком, всеми полями как строки (`inferSchema=false`), `multiLine=true` и `escape='"'` (описания товаров бывают многострочными и содержат кавычки). Колонки: `invoice_id`, `stock_code`, `description`, `quantity`, `invoice_at`, `unit_price`, `customer_id`, `country`. `quantity` приводится к `long`, `unit_price` — к `decimal(20,6)`, `invoice_at` разбирается форматом `yyyy-MM-dd'T'HH:mm:ss` без сдвига часового пояса.

#### Scenario: Многострочное описание
- WHEN описание товара содержит перевод строки и кавычки внутри кавычек
- THEN строка разбирается как одна запись, и её поля не смещаются

### Requirement: Положительная покупка
Положительной покупкой SHALL считаться строка с непустым `customer_id`, `quantity > 0`, `unit_price > 0` и `invoice_id`, не начинающимся с `C` без учёта регистра. Пустое описание SHALL NOT исключать строку; одинаковые товарные строки SHALL NOT удаляться.

#### Scenario: Отмена в нижнем регистре
- WHEN номер заказа равен `c1`
- THEN строка не участвует ни в признаках, ни в метках

#### Scenario: Повтор товарной строки
- WHEN одна и та же строка встречается в заказе дважды
- THEN оба вхождения входят в сумму, а заказ считается один раз

### Requirement: Окна и полнота наблюдения
Для каждого снимка с датой `t` история SHALL быть полуоткрытым интервалом `[t − history_days, t)`, будущее — `[t, t + horizon_days)`, в календарных днях. Если для любого снимка `t − history_days < observed_from` или `t + horizon_days > observed_until`, весь запрос SHALL отвергаться кодом `INCOMPLETE_OBSERVATION` до любой записи результата. Допустимым клиентом снимка SHALL быть клиент хотя бы с одной положительной покупкой в истории; события будущего SHALL NOT влиять на признаки и состав клиентов снимка.

#### Scenario: Граничные секунды
- WHEN заказ клиента оформлен в `t − 1 секунда`, а другой ровно в `t`
- THEN первый входит в признаки, второй — в будущее окно (`label = 1`)

#### Scenario: Конец горизонта
- WHEN единственное будущее событие клиента ровно в `t + horizon_days`
- THEN `label = 0`, так как конец окна в него не входит

#### Scenario: Клиент только из будущего
- WHEN у клиента нет покупок в истории, но есть в будущем окне
- THEN клиента нет среди примеров снимка

### Requirement: Признаки и метка
По истории каждого допустимого клиента SHALL вычисляться `order_count` = число различных `invoice_id` (`long`), `total_amount` = сумма `quantity × unit_price` в точной десятичной арифметике (`decimal(20,6)`), `average_order_amount` = `bround(total_amount / order_count, 2)` (half even) в `decimal(20,2)`. Метка `label` SHALL быть 1, если в будущем окне есть положительная покупка клиента, иначе 0. Денежные значения SHALL NOT вычисляться через float.

#### Scenario: Ничья при округлении
- WHEN у клиента два заказа на общую сумму 2.010000
- THEN `average_order_amount` равен 1.00

#### Scenario: Малая сумма
- WHEN у клиента один заказ на 0.005000
- THEN `total_amount = 0.005000` и `average_order_amount = 0.00`

### Requirement: Таблицы примеров
Для каждого объявленного снимка SHALL записываться Parquet `runs/<id>/examples/<split>/` (один part-файл, `coalesce(1)`, режим `overwrite`) со столбцами строго в порядке: `customer_id` string, `as_of` string (дата снимка `YYYY-MM-DDTHH:MM:SS`), `order_count` int64, `total_amount` decimal(20,6), `average_order_amount` decimal(20,2), `label` int64, `split` string. Пустая часть SHALL всё равно содержать читаемый Parquet с этой схемой. После записи SHALL удаляться все ключи `examples/`, оканчивающиеся на `/` или `/_SUCCESS`, и проверяться наличие `.parquet` в каждой части. Затем SHALL записываться `runs/<id>/examples/manifest.json` с полями `contract_version`, `execution_id`, `dataset_version`, `input_sha256`, `observed_from`, `observed_until`, `history_days`, `horizon_days`, `schema` (список `{name, type}`), `snapshots` (для каждой части `split`, `as_of`, `history_start`, `history_end`, `future_start`, `future_end`, `n`, `n_positive`).

#### Scenario: Публичный маленький пример
- WHEN DAG выполняется на публичном примере курса (train 2024-04-01, validation 2024-06-01, test 2024-08-01)
- THEN части содержат соответственно 8, 5 и 1 строку, и каждая строка совпадает с эталонной до последнего знака

#### Scenario: Только parquet в частях
- WHEN Spark дописывает служебный `_SUCCESS`
- THEN после стадии в `examples/<split>/` остаются только `.parquet`
