"""feature-service, 8081: выдача вектора из 8 признаков по client_id+as_of из Redis."""
from __future__ import annotations

import json
import sys

sys.path.insert(0, "/opt/hw5/src")

import redis  # noqa: E402

from hw5.common import FEATURE_NAMES, redis_client  # noqa: E402
from hw5.httpd import ApiError, serve  # noqa: E402

STORE = redis_client()


def get_features(query, _body):
    client_id = query.get("client_id")
    as_of = query.get("as_of")
    if not client_id or not as_of:
        raise ApiError(400, "invalid_request", "нужны параметры client_id и as_of")
    # as_of приходит как дата (YYYY-MM-DD); снимки в request.json — полночь.
    key = f"hw4:features:{client_id}:{as_of}T00:00:00"
    try:
        raw = STORE.get(key)
    except redis.exceptions.RedisError as error:
        raise ApiError(503, "features_unavailable", f"Redis недоступен: {error}") from error
    if raw is None:
        raise ApiError(404, "feature_not_found", f"нет ключа признаков на {as_of}")
    payload = json.loads(raw)
    features = {name: payload[name] for name in FEATURE_NAMES}
    return 200, {"client_id": client_id, "as_of": as_of, "features": features}


def livez(_query, _body):
    return 200, {"status": "alive"}


if __name__ == "__main__":
    serve({("GET", "/features"): get_features, ("GET", "/livez"): livez}, 8081)
