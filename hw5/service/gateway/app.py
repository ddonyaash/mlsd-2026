"""gateway, 8080: единственный публичный вход. /health, /predict, /predict/batch,
/model, /admin/activate (HW4, TECHNICAL.md §3.6) и GET /predictions/{request_id} (§7).

До первичной активации /health и синхронный /predict обслуживает модель по
умолчанию из config/models.json; потоковые задания ok ждут именно активации
(hw4.active_model), а не модели по умолчанию (§1, §9).

Отказы зависимостей переводятся в объявленные ошибки:
Redis/feature-service -> 503 features_unavailable,
MLflow/model-service -> 503 model_unavailable,
Postgres (состояние активной версии) -> 503 not_ready.
"""
from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import date

sys.path.insert(0, "/opt/hw5/src")

import psycopg2  # noqa: E402
import redis  # noqa: E402

from hw5.common import pg_connect, redis_client  # noqa: E402
from hw5.httpd import ApiError, error_body, serve  # noqa: E402
from hw5.schema import ensure_schema  # noqa: E402

FEATURE_SERVICE = os.getenv("FEATURE_SERVICE_URL", "http://feature-service:8081")
MODEL_SERVICE = os.getenv("MODEL_SERVICE_URL", "http://model-service:8082")
ALLOWED_MODELS = {"hw4-logistic", "hw4-boosting"}
FEATURE_TIMEOUT = 5
MODEL_TIMEOUT = 20

STORE = redis_client()


def _default_model() -> dict:
    path = os.getenv("MODELS_CONFIG", "/app/config/models.json")
    try:
        with open(path, encoding="utf-8") as stream:
            config = json.load(stream)
        return {"model_name": config["default_model"], "model_version": str(config["default_version"])}
    except (OSError, ValueError, KeyError):
        return {"model_name": "hw4-logistic", "model_version": "1"}


DEFAULT_MODEL = _default_model()


def _http(method: str, url: str, payload: object | None = None, timeout: float = 5):
    request = urllib.request.Request(url, method=method)
    if payload is not None:
        request.data = json.dumps(payload).encode("utf-8")
        request.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        raw = error.read().decode("utf-8", "replace")
        try:
            return error.code, json.loads(raw)
        except ValueError:
            return error.code, None
    except (OSError, ValueError):  # URLError, таймауты, обрыв соединения, битый JSON
        return None, None


def _error_code(body) -> str | None:
    if isinstance(body, dict) and isinstance(body.get("error"), dict):
        return body["error"].get("code")
    return None


def _active_model() -> dict | None:
    try:
        conn = pg_connect()
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"Postgres недоступен: {error}") from error
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "SELECT model_name, model_version, activation_id, state_id "
                "FROM hw4.active_model ORDER BY id DESC LIMIT 1"
            )
            row = cur.fetchone()
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"состояние активной версии недоступно: {error}") from error
    finally:
        conn.close()
    if row is None:
        return None
    return {"model_name": row[0], "model_version": row[1], "activation_id": row[2], "state_id": row[3]}


def _require_active() -> dict:
    active = _active_model()
    if active is None:
        raise ApiError(503, "not_ready", "активная версия ещё не выбрана")
    return active


def _valid_date(value: object) -> bool:
    if not isinstance(value, str) or len(value) != 10:
        return False
    try:
        date.fromisoformat(value)
        return True
    except ValueError:
        return False


def _client_exists(client_id: str) -> bool:
    pattern = f"hw4:features:{client_id}:*"
    try:
        for _ in STORE.scan_iter(match=pattern, count=500):
            return True
        return False
    except redis.exceptions.RedisError as error:
        raise ApiError(503, "features_unavailable", f"Redis недоступен: {error}") from error


def _serving_model() -> dict:
    """Активная версия, а до первой активации — модель по умолчанию, если её можно загрузить."""
    active = _active_model()
    if active is not None:
        return active
    status, _ = _http("POST", f"{MODEL_SERVICE}/load", DEFAULT_MODEL, timeout=MODEL_TIMEOUT)
    if status != 200:
        raise ApiError(503, "not_ready", "активная версия ещё не готова")
    return dict(DEFAULT_MODEL)


def health(_query, _body):
    try:
        serving = _serving_model()
    except ApiError:
        return 503, {"status": "not_ready"}
    return 200, {"status": "ok", "model_name": serving["model_name"], "model_version": serving["model_version"]}


def livez(_query, _body):
    return 200, {"status": "alive"}


def prediction(query, _body):
    request_id = query.get("_tail", "")
    if not request_id or "/" in request_id:
        raise ApiError(404, "prediction_not_found", "request_id не принят")
    try:
        conn = pg_connect()
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"Postgres недоступен: {error}") from error
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT body FROM hw5.predictions WHERE request_id = %s", (request_id,))
            row = cur.fetchone()
            if row is not None:
                return 200, row[0] if isinstance(row[0], dict) else json.loads(row[0])
            cur.execute("SELECT 1 FROM hw5.requests WHERE request_id = %s", (request_id,))
            if cur.fetchone() is not None:
                return 200, {"request_id": request_id, "status": "pending"}
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"хранилище прогнозов недоступно: {error}") from error
    finally:
        conn.close()
    raise ApiError(404, "prediction_not_found", f"request_id {request_id} не принят")


def model_info(_query, _body):
    return 200, _require_active()


def admin_activate(_query, body):
    if not isinstance(body, dict):
        raise ApiError(400, "invalid_request", "тело должно быть JSON-объектом")
    model_name = body.get("model_name")
    model_version = body.get("model_version")
    activation_id = body.get("activation_id")
    if (
        not isinstance(model_name, str)
        or not model_name
        or isinstance(model_version, bool)
        or not isinstance(model_version, (str, int))
        or str(model_version) == ""
        or not isinstance(activation_id, str)
        or not activation_id
    ):
        raise ApiError(400, "invalid_request", "нужны model_name, model_version, activation_id")
    model_version = str(model_version)

    try:
        conn = pg_connect()
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"Postgres недоступен: {error}") from error
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "SELECT model_name, model_version, state_id FROM hw4.active_model WHERE activation_id = %s",
                (activation_id,),
            )
            existing = cur.fetchone()
        if existing is not None:
            # Идемпотентность: повтор activation_id -> тот же state_id, без нового изменения.
            return 200, {
                "model_name": existing[0],
                "model_version": existing[1],
                "activation_id": activation_id,
                "state_id": existing[2],
            }

        if model_name not in ALLOWED_MODELS:
            raise ApiError(404, "model_not_found", f"модели {model_name} нет в MLflow")
        # Активируем только версию, которую model-service реально может загрузить.
        status, load_body = _http(
            "POST",
            f"{MODEL_SERVICE}/load",
            {"model_name": model_name, "model_version": model_version},
            timeout=MODEL_TIMEOUT,
        )
        if status is None:
            raise ApiError(503, "model_unavailable", "model-service недоступен")
        if status == 404:
            raise ApiError(404, "model_not_found", f"{model_name} v{model_version} нет в MLflow")
        if status != 200:
            raise ApiError(503, "model_unavailable", f"model-service: {_error_code(load_body) or status}")

        state_id = str(uuid.uuid4())
        with conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO hw4.active_model (model_name, model_version, activation_id, state_id) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (activation_id) DO NOTHING",
                (model_name, model_version, activation_id, state_id),
            )
            cur.execute("SELECT state_id FROM hw4.active_model WHERE activation_id = %s", (activation_id,))
            state_id = cur.fetchone()[0]
    except psycopg2.Error as error:
        raise ApiError(503, "not_ready", f"состояние активной версии недоступно: {error}") from error
    finally:
        conn.close()
    return 200, {
        "model_name": model_name,
        "model_version": model_version,
        "activation_id": activation_id,
        "state_id": state_id,
    }


def _predict_one(client_id: object, as_of: object, active: dict | None = None) -> dict:
    if not isinstance(client_id, str) or not client_id or not _valid_date(as_of):
        raise ApiError(400, "invalid_request", "нужны client_id (строка) и as_of (YYYY-MM-DD)")
    if not _client_exists(client_id):
        raise ApiError(404, "client_not_found", f"клиент {client_id} не найден в истории")

    query = urllib.parse.urlencode({"client_id": client_id, "as_of": as_of})
    status, body = _http("GET", f"{FEATURE_SERVICE}/features?{query}", timeout=FEATURE_TIMEOUT)
    if status is None:
        raise ApiError(503, "features_unavailable", "feature-service недоступен")
    if status == 404:
        raise ApiError(404, "feature_not_found", f"нет признаков на {as_of}")
    if status != 200 or not isinstance(body, dict) or not isinstance(body.get("features"), dict):
        raise ApiError(503, "features_unavailable", f"feature-service: {_error_code(body) or status}")
    features = body["features"]

    if active is None:
        active = _serving_model()

    status, model_body = _http(
        "POST",
        f"{MODEL_SERVICE}/predict",
        {"model_name": active["model_name"], "model_version": active["model_version"], "features": features},
        timeout=MODEL_TIMEOUT,
    )
    if status is None:
        raise ApiError(503, "model_unavailable", "model-service недоступен")
    if status == 404:
        raise ApiError(404, "model_not_found", "модель или версия не найдена в MLflow")
    if status == 409:
        raise ApiError(409, "incompatible_model", "схема модели не совпадает с признаками")
    if status != 200 or not isinstance(model_body, dict) or "probability" not in model_body:
        raise ApiError(503, "model_unavailable", f"model-service: {_error_code(model_body) or status}")

    return {
        "client_id": client_id,
        "as_of": as_of,
        "probability": model_body["probability"],
        "model_name": active["model_name"],
        "model_version": active["model_version"],
        "feature_key": f"hw4:features:{client_id}:{as_of}",
    }


def predict(_query, body):
    if not isinstance(body, dict):
        raise ApiError(400, "invalid_request", "тело должно быть JSON-объектом")
    return 200, _predict_one(body.get("client_id"), body.get("as_of"))


def predict_batch(_query, body):
    if not isinstance(body, dict) or not isinstance(body.get("items"), list):
        raise ApiError(400, "invalid_request", "нужен список items")
    # Одна активная версия на весь пакет, даже если активация сменится посреди.
    active = _serving_model()
    results = []
    for index, item in enumerate(body["items"]):
        client_id = item.get("client_id") if isinstance(item, dict) else None
        as_of = item.get("as_of") if isinstance(item, dict) else None
        try:
            prediction = _predict_one(client_id, as_of, active)
            # Поля прогноза лежат и на верхнем уровне элемента, и в "result":
            # контракт не фиксирует вложенность, читатель найдёт их в обоих местах.
            entry = {"index": index, "ok": True, **prediction, "result": prediction}
        except ApiError as error:
            # Ошибка элемента не роняет пакет: длина и порядок совпадают с запросом.
            entry = {"index": index, "ok": False, "client_id": client_id, "as_of": as_of, "status": error.status}
            entry.update(error_body(error.code, error.message))
        results.append(entry)
    return 200, {
        "model_name": active["model_name"],
        "model_version": active["model_version"],
        "results": results,
    }


if __name__ == "__main__":
    ensure_schema(init_clock=False)
    serve(
        {
            ("GET", "/livez"): livez,
            ("GET", "/predictions/*"): prediction,
            ("GET", "/health"): health,
            ("POST", "/predict"): predict,
            ("POST", "/predict/batch"): predict_batch,
            ("GET", "/model"): model_info,
            ("POST", "/admin/activate"): admin_activate,
        },
        8080,
    )
