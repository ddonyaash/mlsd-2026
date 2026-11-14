"""model-service, 8082: применение модели (pipeline.joblib) из MLflow Model Registry."""
from __future__ import annotations

import json
import os
import sys
import threading

sys.path.insert(0, "/opt/hw4/src")

import mlflow  # noqa: E402

from hw4.httpd import ApiError, serve  # noqa: E402

mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))

_LOCK = threading.Lock()
_CACHE: dict[tuple[str, str], tuple] = {}


def _load(model_name: str, model_version: str):
    key = (model_name, model_version)
    with _LOCK:
        if key in _CACHE:
            return _CACHE[key]
        import joblib
        from mlflow.artifacts import download_artifacts

        try:
            local_dir = download_artifacts(artifact_uri=f"models:/{model_name}/{model_version}")
        except Exception as error:  # noqa: BLE001
            raise ApiError(404, "model_not_found", f"{model_name} v{model_version}: {error}") from error
        pipeline_path = os.path.join(local_dir, "pipeline.joblib")
        schema_path = os.path.join(local_dir, "schema.json")
        if not os.path.isfile(pipeline_path) or not os.path.isfile(schema_path):
            raise ApiError(404, "model_not_found", f"{model_name} v{model_version}: нет артефактов")
        pipeline = joblib.load(pipeline_path)
        with open(schema_path, encoding="utf-8") as stream:
            schema = json.load(stream)
        entry = (pipeline, list(schema["features"]))
        _CACHE[key] = entry
        return entry


def predict(_query, body):
    if not isinstance(body, dict):
        raise ApiError(400, "invalid_request", "тело должно быть JSON-объектом")
    model_name = body.get("model_name")
    model_version = body.get("model_version")
    features = body.get("features")
    if (
        not isinstance(model_name, str)
        or not model_name
        or not isinstance(model_version, (str, int))
        or not isinstance(features, dict)
    ):
        raise ApiError(400, "invalid_request", "нужны model_name, model_version, features")
    pipeline, schema_features = _load(model_name, str(model_version))
    if set(schema_features) != set(features):
        raise ApiError(409, "incompatible_model", "признаки запроса не совпадают со schema.json модели")
    try:
        row = [[float(features[name]) for name in schema_features]]
    except (TypeError, ValueError) as error:
        raise ApiError(400, "invalid_request", f"нечисловой признак: {error}") from error
    probability = float(pipeline.predict_proba(row)[0][1])
    return 200, {"probability": probability}


if __name__ == "__main__":
    serve({("POST", "/predict"): predict}, 8082)
