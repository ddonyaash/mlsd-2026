"""Shared configuration, time helpers, features, hashing and HTTP helpers."""

from __future__ import annotations

import hashlib
import json
import math
import os
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from typing import Any

WEEK = timedelta(days=7)
TREND_ORIGIN = date(2015, 1, 5)
EVENTS_STREAM = "hw6:events"
REQUESTS_STREAM = "hw6:requests"
GROUP = "hw6-workers"
CONSUMER = "stream-worker-1"
PIPELINE_MODEL = "demand-ridge"
MAX_LAG = 104


def env(name: str, default: str) -> str:
    return os.environ.get(name) or default


INPUT_DIR = Path(env("HW6_INPUT_DIR", "/input"))
VALIDATION_DIR = Path(env("HW6_VALIDATION_DIR", "/validation"))
MODELS_DIR = Path(env("HW6_MODELS_DIR", "/models"))
STATE_DB = env("HW6_STATE_DB", "/state/hw6.db")
CONFIG_POLICY = Path(env("HW6_CONFIG_POLICY", "/app/config/policy.json"))
REDIS_HOST = env("HW6_REDIS_HOST", "redis")
REDIS_PORT = int(env("HW6_REDIS_PORT", "6379"))
MLFLOW_URL = env("HW6_MLFLOW_URL", "http://mlflow:5000")
WORKER_URL = env("HW6_WORKER_URL", "http://stream-worker:8091")
TRAINER_URL = env("HW6_TRAINER_URL", "http://trainer:8095")
MODEL_HOST_URL = env("HW6_MODEL_HOST_URL", "http://model-host:8099")


# ---------------------------------------------------------------- time ----
def utcnow() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_day(value: Any) -> date | None:
    if not isinstance(value, str) or len(value) != 10:
        return None
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.isoformat() == value else None


def week_start(day: date) -> date:
    return day - timedelta(days=day.weekday())


def full_weeks(start: date, end: date) -> list[date]:
    first = week_start(start)
    if first < start:
        first += WEEK
    weeks = []
    current = first
    while current + WEEK <= end:
        weeks.append(current)
        current += WEEK
    return weeks


def is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


# ------------------------------------------------------------- inputs -----
def _read_json(path: Path) -> Any:
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def request_doc() -> dict[str, Any]:
    return _read_json(INPUT_DIR / "request.json")


def calendar() -> dict[str, date]:
    doc = request_doc()
    return {
        key: date.fromisoformat(doc[key])
        for key in ("observed_from", "observed_until", "train_from", "eval_from", "reference_until")
    }


def policy() -> dict[str, Any]:
    """config/policy.json overlaid by request.json.policy (request wins)."""
    merged: dict[str, Any] = {"retrain_enabled": True}
    try:
        merged.update(_read_json(CONFIG_POLICY))
    except (OSError, ValueError):
        pass
    try:
        merged.update(request_doc().get("policy") or {})
    except (OSError, ValueError):
        pass
    merged["retrain_enabled"] = merged.get("retrain_enabled", True) is not False
    return merged


@lru_cache(maxsize=1)
def slices() -> tuple[list[str], dict[str, list[int]], dict[int, int]]:
    doc = _read_json(INPUT_DIR / "slices.json")
    table = doc["slices"] if isinstance(doc, dict) and "slices" in doc else doc
    names = list(table)
    zones = {name: [int(z) for z in table[name]] for name in names}
    zone_to_slice = {z: i for i, name in enumerate(names) for z in zones[name]}
    return names, zones, zone_to_slice


def validation_path() -> Path | None:
    for candidate in (VALIDATION_DIR / "validation.json", INPUT_DIR / "validation.json"):
        if candidate.is_file():
            return candidate
    return None


def candidates_manifest() -> dict[str, Any] | None:
    for candidate in (INPUT_DIR / "candidates" / "manifest.json",):
        if candidate.is_file():
            try:
                return _read_json(candidate)
            except (OSError, ValueError):
                return None
    return None


# ------------------------------------------------------------ hashing -----
def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def dir_digest(path: Path) -> str | None:
    if not path.is_dir():
        return None
    digest = hashlib.sha256()
    for item in sorted(p for p in path.iterdir() if p.is_file()):
        digest.update(item.name.encode())
        digest.update(sha256_file(item).encode())
    return digest.hexdigest()


def file_digest(path: Path | None) -> str | None:
    if path is None or not path.is_file():
        return None
    return sha256_file(path)


# ----------------------------------------------------------- features -----
SUPPORTED_FIXED = {"week_sin", "week_cos", "trend", "month_sin", "month_cos"}


def feature_supported(name: Any) -> bool:
    if not isinstance(name, str):
        return False
    if name in SUPPORTED_FIXED:
        return True
    for prefix in ("lag_", "ma_"):
        if name.startswith(prefix):
            tail = name[len(prefix):]
            return tail.isdigit() and 1 <= int(tail) <= MAX_LAG and str(int(tail)) == tail
    return False


def schema_compatible(order: Any) -> bool:
    return (
        isinstance(order, list)
        and len(order) > 0
        and len(set(order)) == len(order)
        and all(feature_supported(n) for n in order)
    )


def feature_value(name: str, history: list[float], as_of: date) -> float:
    """history[k-1] = D(as_of - 7k days), 0 for weeks before observed_from."""
    if name.startswith("lag_"):
        return float(history[int(name[4:]) - 1])
    if name.startswith("ma_"):
        k = int(name[3:])
        return float(sum(history[:k]) / k)
    if name in ("week_sin", "week_cos"):
        angle = 2 * math.pi * (as_of.isocalendar()[1] - 1) / 52
        return math.sin(angle) if name == "week_sin" else math.cos(angle)
    if name in ("month_sin", "month_cos"):
        angle = 2 * math.pi * (as_of.month - 1) / 12
        return math.sin(angle) if name == "month_sin" else math.cos(angle)
    if name == "trend":
        return (as_of - TREND_ORIGIN).days / 364
    raise KeyError(name)


def vector_for(order: list[str], history: list[float], as_of: date) -> list[float]:
    return [feature_value(name, history, as_of) for name in order]


def load_schema(model_dir: Path) -> list[str] | None:
    try:
        order = _read_json(model_dir / "schema.json")["feature_order"]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return order if isinstance(order, list) else None


# --------------------------------------------------------------- http -----
class HttpError(Exception):
    def __init__(self, status: int, body: Any):
        super().__init__(f"HTTP {status}")
        self.status = status
        self.body = body


def http_json(
    method: str,
    url: str,
    body: Any = None,
    headers: dict[str, str] | None = None,
    timeout: float = 10.0,
) -> Any:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, method=method)
    request.add_header("Content-Type", "application/json")
    for key, value in (headers or {}).items():
        request.add_header(key, value)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            parsed = json.loads(raw.decode() or "null")
        except ValueError:
            parsed = None
        raise HttpError(error.code, parsed) from None
    return json.loads(raw.decode() or "null")


def wait_for(predicate, timeout: float, interval: float = 0.25) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if predicate():
                return True
        except Exception:  # noqa: BLE001 - polling helper
            pass
        time.sleep(interval)
    return False


def rid_key(rid: str) -> tuple[int, int]:
    ms, _, seq = (rid or "0-0").partition("-")
    try:
        return int(ms), int(seq or 0)
    except ValueError:
        return 0, 0
