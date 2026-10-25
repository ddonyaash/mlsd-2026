"""Общие утилиты HW3: запрос запуска, S3, ошибки стадий."""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

CONTRACT_VERSION = "hw3-temporal-v1"
BUCKET = os.getenv("S3_BUCKET", "hw3")
INPUT_ROOT = Path(os.getenv("HW3_INPUT_ROOT", "/input"))
TS_FORMAT = "%Y-%m-%dT%H:%M:%S"
SPLITS = ("train", "validation", "test")

_EXECUTION_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_GIT_SHA = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
_REQUIRED_KEYS = (
    "contract_version", "execution_id", "submission_sha", "dataset_version",
    "input_path", "input_sha256", "observed_from", "observed_until",
    "history_days", "horizon_days", "snapshots",
)


class StageError(Exception):
    """Понятный отказ стадии: код из раздела 9 контракта и короткое сообщение."""

    def __init__(self, code: str, message: str):
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")


@dataclass(frozen=True)
class RunContext:
    request: dict
    request_bytes: bytes
    request_path: str

    @property
    def execution_id(self) -> str:
        return self.request["execution_id"]

    @property
    def prefix(self) -> str:
        """Каталог результатов этого исполнения в бакете."""
        return f"runs/{self.execution_id}/"

    def export_env(self) -> None:
        """Метаданные запуска для задач (раздел 4 контракта)."""
        os.environ.update(
            HW3_EXECUTION_ID=self.execution_id,
            HW3_SUBMISSION_SHA=self.request["submission_sha"],
            HW3_DATASET_VERSION=self.request["dataset_version"],
            HW3_INPUT_SHA256=self.request["input_sha256"],
        )
        os.environ.setdefault("MLFLOW_TRACKING_URI", "http://mlflow:5000")


def parse_ts(value: object, name: str) -> datetime:
    """Строго `YYYY-MM-DDTHH:MM:SS`, без пояса."""
    if not isinstance(value, str):
        raise StageError("INVALID_REQUEST", f"{name}: ожидается строка")
    try:
        parsed = datetime.strptime(value, TS_FORMAT)
    except ValueError:
        raise StageError("INVALID_REQUEST", f"{name}: формат {TS_FORMAT}") from None
    if parsed.strftime(TS_FORMAT) != value:
        raise StageError("INVALID_REQUEST", f"{name}: формат {TS_FORMAT}")
    return parsed


def validate_request(request: object) -> dict:
    if not isinstance(request, dict):
        raise StageError("INVALID_REQUEST", "запрос должен быть JSON-объектом")
    missing = [key for key in _REQUIRED_KEYS if key not in request]
    if missing:
        raise StageError("INVALID_REQUEST", "нет полей: " + ", ".join(missing))
    if request["contract_version"] != CONTRACT_VERSION:
        raise StageError("INVALID_REQUEST", "contract_version не поддерживается")
    for key in ("execution_id", "submission_sha", "dataset_version", "input_path", "input_sha256"):
        if not isinstance(request[key], str) or not request[key]:
            raise StageError("INVALID_REQUEST", f"{key}: ожидается непустая строка")
    if not _EXECUTION_ID.fullmatch(request["execution_id"]):
        raise StageError("INVALID_REQUEST", "execution_id: допустимы [A-Za-z0-9_-]{1,64}")
    if not _GIT_SHA.fullmatch(request["submission_sha"]):
        raise StageError("INVALID_REQUEST", "submission_sha: ожидается полный SHA")
    if not _SHA256.fullmatch(request["input_sha256"]):
        raise StageError("INVALID_REQUEST", "input_sha256: ожидается 64 hex-символа")
    for key in ("history_days", "horizon_days"):
        value = request[key]
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise StageError("INVALID_REQUEST", f"{key}: ожидается положительное целое")
    start = parse_ts(request["observed_from"], "observed_from")
    end = parse_ts(request["observed_until"], "observed_until")
    if start >= end:
        raise StageError("INVALID_REQUEST", "observed_from должен быть раньше observed_until")
    snapshots = request["snapshots"]
    if not isinstance(snapshots, list) or not snapshots:
        raise StageError("INVALID_REQUEST", "snapshots: ожидается непустой список")
    seen = set()
    for item in snapshots:
        if not isinstance(item, dict) or item.get("split") not in SPLITS:
            raise StageError("INVALID_REQUEST", "snapshots: split из train/validation/test")
        parse_ts(item.get("as_of"), "snapshots.as_of")
        if item["split"] in seen:
            raise StageError("INVALID_REQUEST", "snapshots: split повторяется")
        seen.add(item["split"])
    return request


def load_context(request_path: object, run_id: str) -> RunContext:
    """Читает запрос из /input и сверяет его с dag_run_id."""
    if not isinstance(request_path, str) or not request_path:
        raise StageError("INVALID_REQUEST", "в conf нет request_path")
    root = INPUT_ROOT.resolve()
    try:
        path = Path(request_path).resolve(strict=True)
        path.relative_to(root)
    except (OSError, ValueError):
        raise StageError("INVALID_REQUEST", "request_path должен указывать на файл в /input") from None
    if not path.is_file():
        raise StageError("INVALID_REQUEST", "request_path не файл")
    raw = path.read_bytes()
    try:
        request = json.loads(raw)
    except ValueError:
        raise StageError("INVALID_REQUEST", "запрос не является JSON") from None
    validate_request(request)
    if request["execution_id"] != run_id:
        raise StageError("INVALID_REQUEST", "execution_id не совпадает с dag_run_id")
    return RunContext(request=request, request_bytes=raw, request_path=str(path))


def resolve_input(request: dict) -> Path:
    """Путь к CSV относительно /input; выход за каталог недопустим."""
    root = INPUT_ROOT.resolve()
    try:
        path = (root / request["input_path"]).resolve(strict=True)
        path.relative_to(root)
    except (OSError, ValueError):
        raise StageError("INVALID_REQUEST", "input_path не найден в /input") from None
    if not path.is_file():
        raise StageError("INVALID_REQUEST", "input_path не файл")
    return path


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _close_after_put(params, **_):
    """SeaweedFS подвешивает запрос, идущий по тому же соединению после PUT с пустым телом
    (например, `_SUCCESS`). Закрываем соединение после каждого PutObject."""
    params["headers"]["Connection"] = "close"


def s3_client():
    import boto3
    from botocore.client import Config

    client = boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "local-hw3"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "local-hw3-only"),
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
            # Сторонние S3-хранилища: контрольные суммы только когда их требует API.
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    client.meta.events.register("before-call.s3.PutObject", _close_after_put)
    return client


def delete_prefix(client, prefix: str) -> int:
    """Удаляет все объекты с префиксом; возвращает их число."""
    removed = 0
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for item in page.get("Contents", []):
            client.delete_object(Bucket=BUCKET, Key=item["Key"])
            removed += 1
    return removed


def ensure_bucket(client, attempts: int = 60) -> None:
    """Создаёт бакет, если его нет; ждёт готовности S3."""
    last: Exception | None = None
    for _ in range(attempts):
        try:
            names = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
            if BUCKET not in names:
                client.create_bucket(Bucket=BUCKET)
            return
        except Exception as error:  # noqa: BLE001 - S3 поднимается независимо
            last = error
            time.sleep(2)
    raise RuntimeError(f"S3 недоступен: {last!r}")


def record_failure(client, execution_id: str, stage: str, error: StageError) -> None:
    """Фиксирует `error_code` и короткое `message` отказа (раздел 9 контракта)."""
    body = json.dumps(
        {"contract_version": CONTRACT_VERSION, "execution_id": execution_id,
         "stage": stage, "error_code": error.code, "message": error.message},
        ensure_ascii=False, sort_keys=True,
    ).encode("utf-8")
    client.put_object(
        Bucket=BUCKET, Key=f"runs/{execution_id}/errors/{stage}.json", Body=body,
        ContentType="application/json",
    )


def put_bytes(client, key: str, body: bytes, content_type: str = "application/octet-stream") -> None:
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType=content_type)


def read_parquet_prefix(client, prefix: str):
    """Все `.parquet` под префиксом одной таблицей; None, если файлов нет."""
    import io

    import pyarrow as pa
    import pyarrow.parquet as pq

    keys = sorted(
        item["Key"]
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
        for item in page.get("Contents", [])
        if item["Key"].endswith(".parquet")
    )
    if not keys:
        return None
    tables = [pq.read_table(io.BytesIO(client.get_object(Bucket=BUCKET, Key=k)["Body"].read())) for k in keys]
    return pa.concat_tables(tables)
