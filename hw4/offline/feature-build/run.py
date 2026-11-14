"""feature-build: считает 8 признаков HW4 для снимков request.json, пишет Parquet в SeaweedFS.

Одноразовый сервис (restart: "no"); должен завершиться с кодом 0.
"""
from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, "/opt/hw4/src")

import json  # noqa: E402

import pandas as pd  # noqa: E402

from hw4.common import BUCKET, FEATURE_NAMES, ensure_bucket, s3_client  # noqa: E402
from hw4.temporal import TS_FORMAT, features_for_snapshot, load_history  # noqa: E402

INPUT_DIR = Path("/input")
KEY = "offline/features/features.parquet"


def main() -> int:
    request = json.loads((INPUT_DIR / "request.json").read_text(encoding="utf-8"))
    history = load_history(INPUT_DIR / request["input_path"])

    rows: list[dict] = []
    for snapshot in request["snapshots"]:
        as_of = datetime.strptime(snapshot["as_of"], TS_FORMAT)
        features = features_for_snapshot(history, as_of)
        for client_id, values in features.items():
            row = {"client_id": client_id, "as_of": snapshot["as_of"]}
            row.update(values)
            rows.append(row)

    frame = pd.DataFrame(rows, columns=["client_id", "as_of", *FEATURE_NAMES])
    local_path = Path("/tmp/features.parquet")
    frame.to_parquet(local_path, index=False)

    client = s3_client()
    ensure_bucket(client)
    client.upload_file(str(local_path), BUCKET, KEY)
    print(f"feature-build: {len(frame)} строк -> s3://{BUCKET}/{KEY}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
