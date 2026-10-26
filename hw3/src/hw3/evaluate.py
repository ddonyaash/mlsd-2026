"""Стадия evaluate: применение зафиксированного комплекта к test и итоговые метрики.

Не обучает моделей и не меняет selection/. Комплект загружается в отдельном процессе.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

import numpy as np

from hw3.common import (
    BUCKET, RunContext, StageError, delete_prefix, put_bytes, read_parquet_prefix, s3_client,
)
from hw3.frames import examples_to_frames, parquet_bytes, predictions_table
from hw3.modeling import dumps, group_metrics, model_id_of

APPLY_SCRIPT = Path(__file__).with_name("apply_bundle.py")
BUNDLE_FILES = ("manifest.json", "pipeline.joblib", "requirements.lock", "schema.json")
GROUPS = (("all", None), ("order_count_eq_1", "slice"))
TOLERANCE = 1e-9


def _get(client, key: str) -> bytes:
    return client.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def _download_bundle(client, prefix: str, directory: Path, selected: dict) -> None:
    """Файлы комплекта из selection/bundle/ и проверка их целостности (INVALID_BUNDLE)."""
    import hashlib

    directory.mkdir(parents=True, exist_ok=True)
    for name in BUNDLE_FILES:
        try:
            (directory / name).write_bytes(_get(client, f"{prefix}selection/bundle/{name}"))
        except client.exceptions.NoSuchKey:
            raise StageError("INVALID_BUNDLE", f"в комплекте нет файла {name}") from None
    manifest = json.loads((directory / "manifest.json").read_text(encoding="utf-8"))
    files = manifest.get("files", [])
    if sorted(f.get("path") for f in files) != ["pipeline.joblib", "requirements.lock", "schema.json"]:
        raise StageError("INVALID_BUNDLE", "manifest.json: ожидаются ровно pipeline.joblib, requirements.lock, schema.json")
    for entry in files:
        if hashlib.sha256((directory / entry["path"]).read_bytes()).hexdigest() != entry["sha256"]:
            raise StageError("INVALID_BUNDLE", f"хеш {entry['path']} не совпадает с манифестом")
    if not (model_id_of(files) == manifest.get("model_id") == selected["model_id"]):
        raise StageError("INVALID_BUNDLE", "model_id комплекта не совпадает с selected.json")


def apply_in_subprocess(bundle_dir: Path, features, work: Path, tag: str) -> np.ndarray:
    """Вероятности класса 1 от загруженного комплекта; процесс не видит S3 и MLflow."""
    source, target = work / f"{tag}-features.parquet", work / f"{tag}-probabilities.json"
    features.to_parquet(source)
    environment = {
        "PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", "/"),
        "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1", "MKL_NUM_THREADS": "1",
    }
    done = subprocess.run(
        [sys.executable, str(APPLY_SCRIPT), "--bundle", str(bundle_dir), "--features", str(source),
         "--output", str(target)],
        env=environment, capture_output=True, text=True, check=False,
    )
    if done.returncode:
        raise StageError("INVALID_BUNDLE", "комплект не загрузился: " + (done.stderr or "")[-300:].strip())
    probabilities = np.array(json.loads(target.read_text(encoding="utf-8"))["probabilities"], dtype="float64")
    if len(probabilities) != len(features) or not np.isfinite(probabilities).all() \
            or (probabilities < 0).any() or (probabilities > 1).any():
        raise StageError("INVALID_BUNDLE", "комплект вернул недопустимые вероятности")
    return probabilities


def test_records(selected_id: str, y, p_selected, p_baseline, in_slice) -> list[dict]:
    """Четыре записи: выбранный вариант и константа, каждая в целом и на срезе."""
    records = []
    for role, experiment_id, probability in (
        ("selected", selected_id, p_selected), ("baseline", "constant", p_baseline),
    ):
        for group, kind in GROUPS:
            mask = np.ones(len(y), dtype=bool) if kind is None else np.asarray(in_slice, dtype=bool)
            records.append({
                "experiment_id": experiment_id, "role": role, "split": "test", "group": group,
                **group_metrics(y[mask], probability[mask]),
            })
    return records


def run(ctx: RunContext) -> None:
    from hw3.tracking import Tracker

    client = s3_client()
    prefix = ctx.prefix
    selected = json.loads(_get(client, prefix + "selection/selected.json"))
    work = Path(tempfile.mkdtemp(prefix="hw3-evaluate-"))
    bundle_dir = work / "bundle"
    _download_bundle(client, prefix, bundle_dir, selected)

    # Применение комплекта к validation: тот же комплект даёт те же вероятности, что при выборе.
    val_table = read_parquet_prefix(client, prefix + "examples/validation/")
    stored = read_parquet_prefix(client, prefix + "selection/validation_predictions.parquet")
    if val_table is not None and stored is not None and val_table.num_rows:
        val_keys, val_x, _, _ = examples_to_frames(val_table)
        mine = {(r["customer_id"], r["as_of"]): r["probability"] for r in stored.to_pylist()
                if r["experiment_id"] == selected["experiment_id"]}
        replay = apply_in_subprocess(bundle_dir, val_x, work, "validation")
        gap = max(abs(float(p) - mine[(c, a)]) for p, c, a in
                  zip(replay, val_keys["customer_id"], val_keys["as_of"]))
        if gap > TOLERANCE:
            raise StageError("INVALID_BUNDLE", f"комплект не воспроизводит validation-вероятности (до {gap:.1e})")

    # Test: пустой или отсутствующий допустим — тогда метрики неопределены (n = 0).
    from pyarrow import Table

    test_table = read_parquet_prefix(client, prefix + "examples/test/")
    if test_table is None:
        test_table = Table.from_pylist([], schema=val_table.schema) if val_table is not None else None
    keys, x_test, y_test, in_slice = examples_to_frames(test_table)
    p_selected = apply_in_subprocess(bundle_dir, x_test, work, "test")
    p_baseline = np.full(len(y_test), float(selected["p_train"]), dtype="float64")

    records = test_records(selected["experiment_id"], y_test, p_selected, p_baseline, in_slice)
    tables = [predictions_table(selected["experiment_id"], keys, y_test, p_selected, in_slice)]
    if selected["experiment_id"] != "constant":
        tables.append(predictions_table("constant", keys, y_test, p_baseline, in_slice))
    import pyarrow as pa

    metrics_doc = {"contract_version": "hw3-temporal-v1", "execution_id": ctx.execution_id, "records": records}
    predictions_bytes = parquet_bytes(pa.concat_tables(tables))

    out = prefix + "evaluation/"
    delete_prefix(client, out)  # повтор стадии заменяет результат целиком
    put_bytes(client, out + "test_predictions.parquet", predictions_bytes)
    put_bytes(client, out + "test_metrics.json", dumps(metrics_doc).encode(), "application/json")

    # MLflow: test-метрики и артефакты в parent run.
    tracker = Tracker(ctx)
    parent_id = tracker.parent()
    scalars = {}
    for record in records:
        for name in ("n", "n_positive", "log_loss", "roc_auc"):
            if record[name] is not None:
                scalars[f"test.{record['role']}.{record['group']}.{name}"] = record[name]
    tracker.log(parent_id, metrics=scalars)
    child_id = selected["mlflow_run_id"]
    tracker.client.update_run(child_id, status="RUNNING")   # логировать можно только в активный run
    tracker.log(child_id, metrics=scalars)
    tracker.finish(child_id)
    (work / "test_metrics.json").write_text(dumps(metrics_doc), encoding="utf-8")
    (work / "test_predictions.parquet").write_bytes(predictions_bytes)
    tracker.artifact(parent_id, work / "test_metrics.json")
    tracker.artifact(parent_id, work / "test_predictions.parquet")

    for r in records:
        ll = "—" if r["log_loss"] is None else f"{r['log_loss']:.4f}"
        auc = "—" if r["roc_auc"] is None else f"{r['roc_auc']:.4f}"
        print(f"test {r['role']:8s} {r['group']:17s} n={r['n']} n_pos={r['n_positive']} log_loss={ll} roc_auc={auc}")
