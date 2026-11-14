"""feature-service, 8081: выдача вектора из 8 признаков по client_id+as_of из Redis."""
from __future__ import annotations

import json
import sys

sys.path.insert(0, "/opt/hw4/src")

from hw4.common import redis_client  # noqa: E402
from hw4.httpd import ApiError, serve  # noqa: E402

STORE = redis_client()


def get_features(query, _body):
    client_id = query.get("client_id")
    as_of = query.get("as_of")
    if not client_id or not as_of:
        raise ApiError(400, "invalid_request", "нужны параметры client_id и as_of")
    # as_of приходит как дата (YYYY-MM-DD); снимки всегда зафиксированы на полночь.
    key = f"hw4:features:{client_id}:{as_of}T00:00:00"
    raw = STORE.get(key)
    if raw is None:
        raise ApiError(404, "feature_not_found", f"нет ключа признаков на {as_of}")
    payload = json.loads(raw)
    features = {name: value for name, value in payload.items() if name not in ("client_id", "as_of")}
    return 200, {"client_id": client_id, "as_of": as_of, "features": features}


if __name__ == "__main__":
    serve({("GET", "/features"): get_features}, 8081)
