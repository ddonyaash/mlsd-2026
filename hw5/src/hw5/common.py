"""Общие утилиты HW5: S3, Postgres, Redis, вход request.json."""
from __future__ import annotations

import json
import os
import time
from datetime import date, datetime, timezone
from pathlib import Path

from hw5.features import FEATURE_NAMES, INT_FEATURES  # noqa: F401 - реэкспорт

BUCKET = os.getenv("S3_BUCKET", "hw4")
INPUT_DIR = Path(os.getenv("HW5_INPUT_ROOT", "/input"))

EVENTS_STREAM = "hw5:events"
REQUESTS_STREAM = "hw5:requests"
GROUP = "hw5-workers"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def iso_utc(moment: datetime | None) -> str | None:
    if moment is None:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def load_request(input_dir: Path = INPUT_DIR) -> dict:
    return json.loads((input_dir / "request.json").read_text(encoding="utf-8"))


def request_date(value: str) -> date:
    """'2011-06-01T00:00:00' -> date(2011, 6, 1)."""
    return datetime.strptime(value[:10], "%Y-%m-%d").date()


def _close_after_put(params, **_):
    """SeaweedFS подвешивает соединение после PUT с пустым телом (фикс HW3)."""
    params["headers"]["Connection"] = "close"


def s3_client():
    import boto3
    from botocore.client import Config

    client = boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "local-hw4"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "local-hw4-only"),
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    client.meta.events.register("before-call.s3.PutObject", _close_after_put)
    return client


def ensure_bucket(client, bucket: str = BUCKET, attempts: int = 60) -> None:
    last = None
    for _ in range(attempts):
        try:
            names = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
            if bucket not in names:
                client.create_bucket(Bucket=bucket)
            return
        except Exception as error:  # noqa: BLE001 - S3 поднимается независимо
            last = error
            time.sleep(2)
    raise RuntimeError(f"S3 недоступен: {last!r}")


def pg_connect():
    import psycopg2

    return psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "airflow"),
        user=os.getenv("PG_USER", "airflow"),
        password=os.getenv("PG_PASSWORD", "airflow"),
        connect_timeout=5,
    )


def redis_client(socket_timeout: float = 5):
    import redis

    return redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
        socket_connect_timeout=2,
        socket_timeout=socket_timeout,
    )
