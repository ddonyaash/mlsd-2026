"""feature-loader: читает Parquet признаков из SeaweedFS, пишет ключи в Redis.

Ключ: hw4:features:<client_id>:<as_of> (as_of — полный ISO-штамп из request.json,
как в snapshots[].as_of). Decimal-значения пишутся строками с полной шкалой
("55.000000"), целые — числами. Одноразовый сервис; должен завершиться с кодом 0.
"""
from __future__ import annotations

import io
import json
import os
import sys
from decimal import Decimal

sys.path.insert(0, "/opt/hw5/src")

import pyarrow.parquet as pq  # noqa: E402

from hw5.common import BUCKET, FEATURE_NAMES, redis_client, s3_client  # noqa: E402

KEY = "offline/features/features.parquet"


def _json_value(value):
    if isinstance(value, Decimal):
        return str(value)
    return value


def rows_from_parquet(data: bytes) -> list[dict]:
    return pq.read_table(io.BytesIO(data)).to_pylist()


def payload_for(row: dict) -> tuple[str, str]:
    key = f"hw4:features:{row['client_id']}:{row['as_of']}"
    payload = {"client_id": str(row["client_id"]), "as_of": str(row["as_of"])}
    for name in FEATURE_NAMES:
        payload[name] = _json_value(row[name])
    return key, json.dumps(payload, ensure_ascii=False)


def main() -> int:
    client = s3_client()
    data = client.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
    rows = rows_from_parquet(data)

    store = redis_client()
    pipe = store.pipeline(transaction=False)
    for row in rows:
        key, value = payload_for(row)
        pipe.set(key, value)
    pipe.execute()
    print(f"feature-loader: {len(rows)} ключей -> Redis")
    return 0


if __name__ == "__main__":
    # os._exit: одноразовый сервис должен выйти с кодом main(), не завися от
    # остановки фоновых потоков pyarrow при завершении интерпретатора.
    code = main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)
