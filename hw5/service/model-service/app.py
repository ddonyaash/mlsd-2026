"""model-service, 8082: применение модели (pipeline.joblib) из MLflow Model Registry.

POST /predict {"model_name","model_version","features"} -> {"probability"}
POST /load    {"model_name","model_version"}            -> {"loaded": true}  (прогрев/проверка при активации)

Ошибки: нет модели/версии -> 404 model_not_found; MLflow недоступен ->
503 model_unavailable (без многоминутных ретраев клиента MLflow).
"""
from __future__ import annotations

import os

# До импорта mlflow: без ретраев с бэкоффом и с коротким таймаутом, иначе при
# остановленном MLflow запрос висит минутами вместо быстрого 503.
os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "0")
os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "5")

import json  # noqa: E402
import sys  # noqa: E402
import tempfile  # noqa: E402
import threading  # noqa: E402
import time  # noqa: E402

sys.path.insert(0, "/opt/hw5/src")

import joblib  # noqa: E402
import mlflow  # noqa: E402
from mlflow.artifacts import download_artifacts  # noqa: E402
from mlflow.exceptions import MlflowException  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

from hw5.httpd import ApiError, serve  # noqa: E402

mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))

NOT_FOUND_CODES = {"RESOURCE_DOES_NOT_EXIST", "INVALID_PARAMETER_VALUE"}

_LOCK = threading.Lock()
_CACHE: dict[tuple[str, str], tuple] = {}
_VERIFIED: dict[tuple[str, str], float] = {}
VERIFY_TTL = 1.0


def _verify(model_name: str, model_version: str) -> None:
    """Версия должна существовать в MLflow прямо сейчас: MLflow — источник правды
    о моделях, поэтому при его отказе отвечаем 503 model_unavailable даже для уже
    загруженной модели. Успешная проверка кэшируется на VERIFY_TTL секунд."""
    key = (model_name, model_version)
    now = time.monotonic()
    if _VERIFIED.get(key, 0.0) > now:
        return
    try:
        MlflowClient().get_model_version(model_name, model_version)
    except MlflowException as error:
        if error.error_code in NOT_FOUND_CODES:
            raise ApiError(404, "model_not_found", f"{model_name} v{model_version} нет в MLflow") from error
        raise ApiError(503, "model_unavailable", f"MLflow недоступен: {error}") from error
    except Exception as error:  # noqa: BLE001 - сетевые ошибки клиента
        raise ApiError(503, "model_unavailable", f"MLflow недоступен: {error}") from error
    _VERIFIED[key] = now + VERIFY_TTL


def _load(model_name: str, model_version: str):
    key = (model_name, model_version)
    _verify(model_name, model_version)
    cached = _CACHE.get(key)
    if cached is not None:
        return cached
    with _LOCK:
        cached = _CACHE.get(key)
        if cached is not None:
            return cached
        try:
            local_dir = download_artifacts(
                artifact_uri=f"models:/{model_name}/{model_version}",
                dst_path=tempfile.mkdtemp(prefix="hw4-model-"),
            )
        except Exception as error:  # noqa: BLE001
            raise ApiError(503, "model_unavailable", f"не удалось скачать артефакты: {error}") from error
        pipeline_path = os.path.join(local_dir, "pipeline.joblib")
        schema_path = os.path.join(local_dir, "schema.json")
        if not os.path.isfile(pipeline_path) or not os.path.isfile(schema_path):
            raise ApiError(404, "model_not_found", f"{model_name} v{model_version}: нет артефактов")
        pipeline = joblib.load(pipeline_path)
        with open(schema_path, encoding="utf-8") as stream:
            schema = json.load(stream)
        # Предоставленные модели HW5 хранят порядок в "feature_order", модели HW4 — в "features".
        order = schema.get("feature_order") or schema.get("features")
        if not isinstance(order, list) or not order:
            raise ApiError(409, "incompatible_model", f"{model_name} v{model_version}: в schema.json нет порядка признаков")
        entry = (pipeline, list(order))
        _CACHE[key] = entry
        return entry


def _model_ref(body) -> tuple[str, str]:
    if not isinstance(body, dict):
        raise ApiError(400, "invalid_request", "тело должно быть JSON-объектом")
    model_name = body.get("model_name")
    model_version = body.get("model_version")
    if not isinstance(model_name, str) or not model_name:
        raise ApiError(400, "invalid_request", "нужен model_name")
    if isinstance(model_version, bool) or not isinstance(model_version, (str, int)) or str(model_version) == "":
        raise ApiError(400, "invalid_request", "нужен model_version")
    return model_name, str(model_version)


def load(_query, body):
    model_name, model_version = _model_ref(body)
    _load(model_name, model_version)
    return 200, {"model_name": model_name, "model_version": model_version, "loaded": True}


def predict(_query, body):
    model_name, model_version = _model_ref(body)
    features = body.get("features")
    if not isinstance(features, dict):
        raise ApiError(400, "invalid_request", "нужен объект features")
    pipeline, schema_features = _load(model_name, model_version)
    if set(schema_features) != set(features):
        raise ApiError(409, "incompatible_model", "признаки запроса не совпадают со schema.json модели")
    try:
        row = [[float(features[name]) for name in schema_features]]
    except (TypeError, ValueError) as error:
        raise ApiError(400, "invalid_request", f"нечисловой признак: {error}") from error
    probability = float(pipeline.predict_proba(row)[0][1])
    return 200, {"probability": probability}


if __name__ == "__main__":
    serve(
        {
            ("POST", "/predict"): predict,
            ("POST", "/load"): load,
            ("GET", "/livez"): lambda _q, _b: (200, {"status": "alive"}),
        },
        8082,
    )
