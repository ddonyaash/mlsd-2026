"""feature-build: считает 8 признаков HW4 для снимков request.json, пишет Parquet в SeaweedFS.

Одноразовый сервис (restart: "no"); должен завершиться с кодом 0.
Типы колонок Parquet — строго по контракту (раздел 4): int -> int64,
decimal(p,s) -> decimal128(p,s).
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, "/opt/hw5/src")

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from hw5.common import BUCKET, ensure_bucket, s3_client  # noqa: E402
from hw5.temporal import TS_FORMAT, features_for_snapshot, load_history  # noqa: E402

INPUT_DIR = Path("/input")
KEY = "offline/features/features.parquet"

SCHEMA = pa.schema(
    [
        ("client_id", pa.string()),
        ("as_of", pa.string()),
        ("order_count_90d", pa.int64()),
        ("total_amount_90d", pa.decimal128(20, 6)),
        ("average_order_amount_90d", pa.decimal128(20, 2)),
        ("days_since_last_order", pa.int64()),
        ("distinct_stock_codes_90d", pa.int64()),
        ("return_rate_90d", pa.decimal128(10, 6)),
        ("order_count_30d", pa.int64()),
        ("total_amount_30d", pa.decimal128(20, 6)),
    ]
)


def _cast(field: pa.Field, value):
    if pa.types.is_decimal(field.type):
        return Decimal(str(value))
    if pa.types.is_integer(field.type):
        return int(value)
    return str(value)


def main(input_dir: Path = INPUT_DIR, upload: bool = True, out: Path = Path("/tmp/features.parquet")) -> int:
    request = json.loads((input_dir / "request.json").read_text(encoding="utf-8"))
    history = load_history(input_dir / request["input_path"])

    columns: dict[str, list] = {field.name: [] for field in SCHEMA}
    for snapshot in request["snapshots"]:
        as_of = datetime.strptime(snapshot["as_of"], TS_FORMAT).date()
        features = features_for_snapshot(history, as_of)
        for client_id in sorted(features):
            row = {"client_id": client_id, "as_of": snapshot["as_of"], **features[client_id]}
            for field in SCHEMA:
                columns[field.name].append(_cast(field, row[field.name]))

    table = pa.Table.from_pydict(columns, schema=SCHEMA)
    pq.write_table(table, out)

    if upload:
        client = s3_client()
        ensure_bucket(client)
        client.upload_file(str(out), BUCKET, KEY)
    print(f"feature-build: {table.num_rows} строк -> s3://{BUCKET}/{KEY}")
    return 0


if __name__ == "__main__":
    # os._exit: одноразовый сервис должен выйти с кодом main(), не завися от
    # остановки фоновых потоков pyarrow при завершении интерпретатора.
    code = main()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)
