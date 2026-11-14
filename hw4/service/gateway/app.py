"""gateway, 8080: единственный публичный вход. /health, /predict, /predict/batch,
/model, /admin/activate — контракт TECHNICAL.md, раздел 8."""
from __future__ import annotations

import json
import os
import sys
import uuid
from datetime import date

sys.path.insert(0, "/opt/hw4/src")

import urllib.error  # noqa: E402
import urllib.request  # noqa: E402

from hw4.common import pg_connect, redis_client  # noqa: E402
from hw4.httpd import ApiError, serve  # noqa: E402

FEATURE_SERVICE = os.getenv("FEATURE_SERVICE_URL", "http://feature-service:8081")
MODEL_SERVICE = os.getenv("MODEL_SERVICE_URL", "http://model-service:8082")
ALLOWED_MODELS = {"hw4-logistic", "hw4-boosting"}

STORE = redis_client()


def _http(method: str, url: str, payload: object | None = None, timeout: int = 10):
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
    except (OSError, urllib.error.URLError):
        return None, None


def _active_model() -> dict | None:
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                "SELECT model_name, model_version, activation_id, state_id "
                "FROM hw4.active_model ORDER BY id DESC LIMIT 1"
            )
            row = cur.fetchone()
    finally:
        conn.close()
    if row is None:
        return None
    return {"model_name": row[0], "model_version": row[1], "activation_id": row[2], "state_id": row[3]}


def _valid_date(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        date.fromisoformat(value)
        return True
    except ValueError:
        return False


def _client_exists(client_id: str) -> bool:
    cursor = 0
    pattern = f"hw4:features:{client_id}:*"
    while True:
        cursor, keys = STORE.scan(cursor=cursor, match=pattern, count=200)
        if keys:
            return True
        if cursor == 0:
            return False


def health(_query, _body):
    active = _active_model()
    if active is None:
        return 503, {"status": "not_ready"}
    return 200, {"status": "ok", "model_name": active["model_name"], "model_version": active["model_version"]}


def model_info(_query, _body):
    active = _active_model()
    if active is None:
        raise ApiError(503, "not_ready", "активная версия ещё не выбрана")
    return 200, active


def admin_activate(_query, body):
    if not isinstance(body, dict):
        raise ApiError(400, "invalid_request", "тело должно быть JSON-объектом")
    model_name = body.get("model_name")
    model_version = body.get("model_version")
    activation_id = body.get("activation_id")
    if (
        not isinstance(model_name, str)
        or model_name not in ALLOWED_MODELS
        or not isinstance(model_version, (str, int))
        or not model_version
        or not isinstance(activation_id, str)
        or not activation_id
    ):
        raise ApiError(400, "invalid_request", "нужны model_name, model_version, activation_id")
    model_version = str(model_version)
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT state_id FROM hw4.active_model WHERE activation_id = %s", (activation_id,))
            existing = cur.fetchone()
            if existing is not None:
                state_id = existing[0]
            else:
                state_id = str(uuid.uuid4())
                cur.execute(
                    "INSERT INTO hw4.active_model (model_name, model_version, activation_id, state_id) "
                    "VALUES (%s, %s, %s, %s)",
                    (model_name, model_version, activation_id, state_id),
                )
    finally:
        conn.close()
    return 200, {
        "model_name": model_name,
        "model_version": model_version,
        "activation_id": activation_id,
        "state_id": state_id,
    }


def _predict_one(client_id: object, as_of: object) -> dict:
    if not isinstance(client_id, str) or not client_id or not _valid_date(as_of):
        raise ApiError(400, "invalid_request", "нужны client_id (строка) и as_of (YYYY-MM-DD)")
    if not _client_exists(client_id):
        raise ApiError(404, "client_not_found", f"клиент {client_id} не найден в истории")

    status, body = _http("GET", f"{FEATURE_SERVICE}/features?client_id={client_id}&as_of={as_of}")
    if status is None:
        raise ApiError(503, "features_unavailable", "feature-service недоступен")
    if status == 404:
        raise ApiError(404, "feature_not_found", f"нет признаков на {as_of}")
    if status != 200 or not isinstance(body, dict):
        raise ApiError(503, "features_unavailable", "feature-service вернул неожиданный ответ")
    features = body["features"]

    active = _active_model()
    if active is None:
        raise ApiError(503, "not_ready", "активная версия ещё не выбрана")

    status, model_body = _http(
        "POST",
        f"{MODEL_SERVICE}/predict",
        {"model_name": active["model_name"], "model_version": active["model_version"], "features": features},
    )
    if status is None:
        raise ApiError(503, "model_unavailable", "model-service недоступен")
    if status == 404:
        raise ApiError(404, "model_not_found", "модель не найдена в MLflow")
    if status == 409:
        raise ApiError(409, "incompatible_model", "схема модели не совпадает с признаками")
    if status != 200 or not isinstance(model_body, dict):
        raise ApiError(503, "model_unavailable", "model-service вернул неожиданный ответ")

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
    results = []
    for item in body["items"]:
        if not isinstance(item, dict):
            raise ApiError(400, "invalid_request", "каждый item должен быть объектом")
        results.append(_predict_one(item.get("client_id"), item.get("as_of")))
    return 200, {"results": results}


if __name__ == "__main__":
    serve(
        {
            ("GET", "/health"): health,
            ("POST", "/predict"): predict,
            ("POST", "/predict/batch"): predict_batch,
            ("GET", "/model"): model_info,
            ("POST", "/admin/activate"): admin_activate,
        },
        8080,
    )
