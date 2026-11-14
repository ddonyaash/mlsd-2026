"""Общие утилиты HW4: S3, Postgres, Redis, константы признаков."""
from __future__ import annotations

import os
import time

BUCKET = os.getenv("S3_BUCKET", "hw4")

FEATURE_NAMES = (
    "order_count_90d",
    "total_amount_90d",
    "average_order_amount_90d",
    "days_since_last_order",
    "distinct_stock_codes_90d",
    "return_rate_90d",
    "order_count_30d",
    "total_amount_30d",
)
INT_FEATURES = frozenset(
    {"order_count_90d", "days_since_last_order", "distinct_stock_codes_90d", "order_count_30d"}
)


def _close_after_put(params, **_):
    """SeaweedFS подвешивает соединение после PUT с пустым телом (например, маркеров).
    Закрываем соединение после каждого PutObject (тот же фикс, что в HW3)."""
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
    )


def ensure_schema(attempts: int = 60) -> None:
    """Создаёт схему/таблицу hw4.active_model; ждёт готовности Postgres."""
    last = None
    for _ in range(attempts):
        try:
            conn = pg_connect()
            try:
                with conn, conn.cursor() as cur:
                    cur.execute("CREATE SCHEMA IF NOT EXISTS hw4")
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS hw4.active_model (
                            id BIGSERIAL PRIMARY KEY,
                            model_name TEXT NOT NULL,
                            model_version TEXT NOT NULL,
                            activation_id TEXT NOT NULL UNIQUE,
                            state_id TEXT NOT NULL,
                            activated_at TIMESTAMPTZ NOT NULL DEFAULT now()
                        )
                        """
                    )
                return
            finally:
                conn.close()
        except Exception as error:  # noqa: BLE001
            last = error
            time.sleep(2)
    raise RuntimeError(f"Postgres недоступен: {last!r}")


def redis_client():
    import redis

    return redis.Redis(
        host=os.getenv("REDIS_HOST", "redis"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
        # Короткие таймауты: при остановленном Redis сервис должен быстро
        # ответить 503 features_unavailable, а не висеть.
        socket_connect_timeout=2,
        socket_timeout=2,
    )
