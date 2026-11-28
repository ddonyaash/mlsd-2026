# serving-api

## ADDED Requirements

### Requirement: Единый формат ошибок
Все сервисы SHALL отвечать на ошибки телом `{"error": {"code": "...", "message": "..."}}` с кодами и статусами: `invalid_request` 400, `client_not_found` 404, `feature_not_found` 404, `model_not_found` 404, `incompatible_model` 409, `features_unavailable` 503, `model_unavailable` 503, `not_ready` 503. HTTP-сервер SHALL быть на stdlib (`ThreadingHTTPServer`).

#### Scenario: Неверный вход
- **WHEN** в `POST /predict` нет `as_of` или `client_id` не строка
- **THEN** ответ `400` с `error.code = invalid_request`

### Requirement: feature-service
`GET /features?client_id=&as_of=YYYY-MM-DD` на порту 8081 SHALL читать ключ `hw4:features:<client_id>:<as_of>T00:00:00` и отвечать `200 {"client_id", "as_of", "features"}`; при отсутствии ключа — `404 feature_not_found`; при ошибке Redis — `503 features_unavailable`.

#### Scenario: Вектор признаков
- **WHEN** запрашивается `client_id=A&as_of=2011-03-01`
- **THEN** `features` совпадает с эталоном фикстуры

### Requirement: model-service
`POST /predict {"model_name","model_version","features"}` и `POST /load {"model_name","model_version"}` на порту 8082 SHALL перед использованием проверять версию через `MlflowClient.get_model_version` (успех кэшируется на 1 секунду), скачивать `models:/<name>/<version>` и кэшировать конвейер в памяти. Отсутствующая версия (`RESOURCE_DOES_NOT_EXIST`, `INVALID_PARAMETER_VALUE`) SHALL давать `404 model_not_found`, недоступный MLflow — `503 model_unavailable`; несовпадение множества признаков со `schema.json` — `409 incompatible_model`. Переменные `MLFLOW_HTTP_REQUEST_MAX_RETRIES=0` и `MLFLOW_HTTP_REQUEST_TIMEOUT=5` SHALL задаваться до импорта mlflow. Ответ — `{"probability": predict_proba(row)[0][1]}`, где `row` — признаки в порядке `schema.json`, приведённые к float.

#### Scenario: MLflow остановлен
- **WHEN** контейнер `mlflow` остановлен и приходит `POST /predict` на gateway
- **THEN** ответ `503` с `error.code = model_unavailable`, а после запуска MLflow сервис восстанавливается

### Requirement: gateway health и model
`GET /health` SHALL отвечать `200 {"status":"ok","model_name","model_version"}` по последней строке `hw4.active_model` (по `id`), иначе `503 {"status":"not_ready"}`; ошибка Postgres SHALL давать `503 not_ready`. `GET /model` SHALL отвечать `200 {"model_name","model_version","activation_id","state_id"}` или `503 not_ready`.

#### Scenario: Нет активной версии
- **WHEN** таблица `hw4.active_model` пуста
- **THEN** `GET /health` возвращает `503 {"status": "not_ready"}`

### Requirement: gateway predict
`POST /predict {"client_id","as_of"}` SHALL проверить вход (строка `client_id`, дата `YYYY-MM-DD`), существование клиента по `SCAN hw4:features:<client_id>:*` (нет ключей — `404 client_not_found`, ошибка Redis — `503 features_unavailable`), получить признаки из feature-service (404 — `feature_not_found`, недоступен — `features_unavailable`), вызвать model-service с активной парой и ответить `200 {"client_id","as_of","probability","model_name","model_version","feature_key"}`, где `feature_key = "hw4:features:<client_id>:<as_of>"` с датой из запроса.

#### Scenario: Неизвестный клиент
- **WHEN** `client_id = NO_SUCH_CLIENT_HW4`
- **THEN** ответ `404 client_not_found`

#### Scenario: Нет ключа на дату
- **WHEN** клиент известен, а на дату нет снимка
- **THEN** ответ `404 feature_not_found`

### Requirement: gateway batch
`POST /predict/batch {"items": [...]}` SHALL отвечать `200 {"model_name","model_version","results"}`, где длина и порядок `results` совпадают с `items`, активная пара читается один раз на пакет, а каждый элемент — `{"index": i, "ok": true, <поля прогноза>, "result": <прогноз>}` или при ошибке `{"index": i, "ok": false, "client_id", "as_of", "status", "error": {"code","message"}}`; ошибка элемента MUST NOT ронять пакет.

#### Scenario: Смешанный пакет
- **WHEN** в пакете есть известная пара и неизвестный клиент
- **THEN** ответ `200`, первый элемент `ok: true`, второй `ok: false` с `error.code = client_not_found`

### Requirement: Идемпотентная активация
`POST /admin/activate {"model_name","model_version","activation_id"}` SHALL при уже известном `activation_id` вернуть сохранённые `model_name`, `model_version`, `state_id` без нового изменения; для нового — проверить загрузку через model-service `/load` (404 — `model_not_found`, иначе отказ — `model_unavailable`), вставить строку с новым `state_id` (uuid4) и вернуть `200 {"model_name","model_version","activation_id","state_id"}`. Имя модели вне `{hw4-logistic, hw4-boosting}` SHALL давать `404 model_not_found`. Состояние SHALL храниться в `hw4.active_model` (`id BIGSERIAL`, `activation_id UNIQUE`) и переживать перезапуск с сохранённым томом.

#### Scenario: Повтор activation_id
- **WHEN** дважды вызвана активация с одним `activation_id`
- **THEN** оба ответа содержат одинаковый `state_id`, а в таблице одна строка с этим `activation_id`
