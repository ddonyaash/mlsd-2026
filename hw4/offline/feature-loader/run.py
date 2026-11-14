"""feature-loader: читает Parquet признаков из SeaweedFS, пишет ключи в Redis.

Ключ: hw4:features:<client_id>:<as_of> (as_of — полный ISO-штамп из request.json,
как в snapshots[].as_of). Одноразовый сервис; должен завершиться с кодом 0.
"""
from __future__ import annotations

import io
import json
import sys

sys.path.insert(0, "/opt/hw4/src")

import pandas as pd  # noqa: E402

from hw4.common import BUCKET, FEATURE_NAMES, redis_client, s3_client  # noqa: E402

KEY = "offline/features/features.parquet"


def main() -> int:
    client = s3_client()
    body = client.get_object(Bucket=BUCKET, Key=KEY)["Body"].read()
    frame = pd.read_parquet(io.BytesIO(body))

    store = redis_client()
    written = 0
    for _, row in frame.iterrows():
        key = f"hw4:features:{row['client_id']}:{row['as_of']}"
        payload = {"client_id": str(row["client_id"]), "as_of": str(row["as_of"])}
        for name in FEATURE_NAMES:
            payload[name] = row[name]
        store.set(key, json.dumps(payload, default=str, ensure_ascii=False))
        written += 1
    print(f"feature-loader: {written} ключей -> Redis")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
