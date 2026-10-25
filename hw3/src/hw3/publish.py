"""Стадия publish: проверка согласованности, result.json и указатель current.json.

Не переобучает модель. Порядок записи: все файлы и result.json, и только затем одним
объектом current.json; при любом сбое новый ready-результат не появляется.
"""
from __future__ import annotations

import hashlib
import json

import numpy as np

from hw3.common import BUCKET, RunContext, put_bytes, read_parquet_prefix, s3_client
from hw3.modeling import dumps, group_metrics, model_id_of

TOLERANCE = 1e-9
REQUIRED = (
    "input/input.csv.gz", "input/request.json", "examples/manifest.json",
    "selection/experiments.json", "selection/validation_predictions.parquet",
    "selection/validation_metrics.json", "selection/selected.json",
    "selection/bundle/manifest.json", "selection/bundle/schema.json",
    "selection/bundle/requirements.lock", "selection/bundle/pipeline.joblib",
    "evaluation/test_predictions.parquet", "evaluation/test_metrics.json",
)


def _list(client, prefix: str) -> list[str]:
    return sorted(
        item["Key"][len(prefix):]
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
        for item in page.get("Contents", [])
    )


def _sha256(client, key: str) -> str:
    digest = hashlib.sha256()
    for block in client.get_object(Bucket=BUCKET, Key=key)["Body"].iter_chunks(1 << 20):
        digest.update(block)
    return digest.hexdigest()


def _verify(client, prefix: str, paths: list[str]) -> dict:
    """Согласованность артефактов исполнения; любое расхождение — отказ без публикации."""
    missing = [p for p in REQUIRED if p not in paths]
    if missing:
        raise RuntimeError("нет обязательных файлов: " + ", ".join(missing))
    if any(p.endswith("/") for p in paths):
        raise RuntimeError("в результате остались ключи-каталоги")
    get = lambda name: json.loads(client.get_object(Bucket=BUCKET, Key=prefix + name)["Body"].read())
    selected = get("selection/selected.json")
    manifest = get("selection/bundle/manifest.json")
    if not (model_id_of(manifest["files"]) == manifest["model_id"] == selected["model_id"]):
        raise RuntimeError("model_id комплекта и selected.json расходятся")
    for entry in manifest["files"]:
        if _sha256(client, f"{prefix}selection/bundle/{entry['path']}") != entry["sha256"]:
            raise RuntimeError(f"хеш {entry['path']} не совпадает с манифестом комплекта")
    experiments = get("selection/experiments.json")
    child = {e["experiment_id"]: e["mlflow_run_id"] for e in experiments["candidates"]}
    if child.get(selected["experiment_id"]) != selected["mlflow_run_id"]:
        raise RuntimeError("mlflow_run_id выбранного варианта расходится с experiments.json")
    # Размеры частей: число строк в Parquet = n из манифеста примеров.
    examples = get("examples/manifest.json")
    for snapshot in examples["snapshots"]:
        table = read_parquet_prefix(client, f"{prefix}examples/{snapshot['split']}/")
        rows = 0 if table is None else table.num_rows
        if table is None or rows != snapshot["n"]:
            raise RuntimeError(f"часть {snapshot['split']}: {rows} строк в Parquet, в манифесте {snapshot['n']}")
    # Test-метрики пересчитываются по сохранённым прогнозам.
    predictions = read_parquet_prefix(client, prefix + "evaluation/test_predictions.parquet").to_pylist()
    for record in get("evaluation/test_metrics.json")["records"]:
        rows = [r for r in predictions if r["experiment_id"] == record["experiment_id"]
                and (record["group"] == "all" or r["in_slice"])]
        fresh = group_metrics(np.array([r["label"] for r in rows]), np.array([r["probability"] for r in rows]))
        for name in ("n", "n_positive"):
            if fresh[name] != record[name]:
                raise RuntimeError(f"test-метрика {name} не пересчитывается: {record['role']}/{record['group']}")
        for name in ("log_loss", "roc_auc"):
            if (fresh[name] is None) != (record[name] is None) or (
                fresh[name] is not None and abs(fresh[name] - record[name]) > TOLERANCE
            ):
                raise RuntimeError(f"test-метрика {name} не пересчитывается: {record['role']}/{record['group']}")
    return selected


def run(ctx: RunContext) -> None:
    from hw3.tracking import Tracker

    client = s3_client()
    prefix = ctx.prefix
    paths = [p for p in _list(client, prefix) if p != "result.json"]
    selected = _verify(client, prefix, paths)

    # MLflow: метки результата и завершение parent. Раньше записи ready в S3: при сбое
    # здесь новый результат не появляется, повтор стадии возобновляет те же run.
    result_uri = f"s3://{BUCKET}/{prefix}result.json"
    tracker = Tracker(ctx)
    parent_id = tracker.parent()
    tracker.client.log_batch(parent_id, tags=tracker._tags({
        "selected_experiment_id": selected["experiment_id"], "model_id": selected["model_id"],
        "result_uri": result_uri, "status": "ready",
    }))
    tracker.finish(parent_id)

    result = {
        "contract_version": "hw3-temporal-v1", "execution_id": ctx.execution_id,
        "submission_sha": ctx.request["submission_sha"], "input_sha256": ctx.request["input_sha256"],
        "model_id": selected["model_id"], "parent_mlflow_run_id": parent_id, "status": "ready",
        "files": [{"path": p, "sha256": _sha256(client, prefix + p)} for p in paths],
    }
    body = dumps(result).encode("utf-8")
    put_bytes(client, prefix + "result.json", body, "application/json")
    pointer = {"execution_id": ctx.execution_id, "result_uri": result_uri,
               "sha256": hashlib.sha256(body).hexdigest()}
    put_bytes(client, "current.json", dumps(pointer).encode("utf-8"), "application/json")  # последним
    print(f"ready: {result_uri}, файлов {len(paths)}, model_id {selected['model_id'][:12]}…")
