"""Стадия train_select: обучение кандидатов на train, выбор по validation, комплект модели.

Читает только examples/train, examples/validation и config/candidates.json.
Test, сырой журнал и старые результаты не используются.
"""
from __future__ import annotations

import io
import json
import os
import tempfile
from pathlib import Path

import numpy as np

from hw3.common import (
    BUCKET, SPLITS, RunContext, StageError, delete_prefix, put_bytes, read_parquet_prefix, s3_client,
)
from hw3.modeling import (
    FEATURES, SEED, SELECTION_RULE, build_pipeline, dumps, group_metrics, load_candidates,
    resolved_params, select_experiment, write_bundle,
)
from hw3.windows import build_windows

CANDIDATES_PATH = os.getenv("HW3_CANDIDATES", "/opt/hw3/config/candidates.json")


def _load_split(client, ctx: RunContext, split: str, empty_code: str):
    """Примеры части, отсортированные по (as_of, customer_id): признаки float64 и метки."""
    import pandas as pd

    table = read_parquet_prefix(client, f"{ctx.prefix}examples/{split}/")
    if table is None or table.num_rows == 0:
        raise StageError(empty_code, f"часть {split} пуста или отсутствует")
    frame = table.to_pandas().sort_values(["as_of", "customer_id"], kind="stable").reset_index(drop=True)
    # decimal → float64 ровно один раз, после точного агрегирования.
    features = pd.DataFrame(
        {name: pd.Series([float(v) for v in frame[name]], dtype="float64") for name, _ in FEATURES}
    )
    return frame[["customer_id", "as_of", "split"]], features, frame["label"].astype("int64").to_numpy(), \
        (frame["order_count"].to_numpy() == 1)


def _predictions_table(experiment_id: str, keys, y, p, in_slice):
    import pyarrow as pa

    schema = pa.schema([
        ("experiment_id", pa.string()), ("customer_id", pa.string()), ("as_of", pa.string()),
        ("split", pa.string()), ("label", pa.int64()), ("probability", pa.float64()), ("in_slice", pa.bool_()),
    ])
    return pa.table({
        "experiment_id": [experiment_id] * len(y), "customer_id": keys["customer_id"].tolist(),
        "as_of": keys["as_of"].tolist(), "split": keys["split"].tolist(), "label": y.tolist(),
        "probability": [float(v) for v in p], "in_slice": in_slice.tolist(),
    }, schema=schema)


def _parquet_bytes(table) -> bytes:
    import pyarrow.parquet as pq

    sink = io.BytesIO()
    pq.write_table(table, sink)
    return sink.getvalue()


def run(ctx: RunContext) -> None:
    from threadpoolctl import threadpool_limits

    from hw3.tracking import Tracker

    candidates = load_candidates(CANDIDATES_PATH)
    client = s3_client()
    train_keys, x_train, y_train, _ = _load_split(client, ctx, "train", "EMPTY_TRAIN")
    if len(set(y_train.tolist())) < 2:
        raise StageError("TRAIN_SINGLE_CLASS", "в train только один класс: обучать нечего")
    val_keys, x_val, y_val, val_slice = _load_split(client, ctx, "validation", "EMPTY_VALIDATION")
    p_train = float(np.sum(y_train)) / len(y_train)

    # 1. Обучение и оценка на validation (в памяти, до выбора).
    results = []
    np.random.seed(SEED)
    for candidate in candidates:
        pipeline = build_pipeline(candidate)
        with threadpool_limits(limits=1):
            pipeline.fit(x_train, y_train)
            classes = list(pipeline.classes_)
            if classes != [0, 1]:
                raise RuntimeError(f"{candidate['experiment_id']}: классы модели {classes}")
            probability = pipeline.predict_proba(x_val)[:, 1]
        metrics = group_metrics(y_val, probability)
        results.append({
            "experiment_id": candidate["experiment_id"], "family": candidate["family"], "config": candidate,
            "pipeline": pipeline, "resolved_params": resolved_params(pipeline), "probability": probability,
            "metrics": metrics, "validation_log_loss": metrics["log_loss"],
        })

    # 2. Правило выбора: только validation.
    chosen = select_experiment(results)

    # 3. Комплект выбранной модели.
    work = Path(tempfile.mkdtemp(prefix="hw3-train-select-"))
    bundle_dir = work / "bundle"
    manifest = write_bundle(chosen["pipeline"], chosen["family"], bundle_dir)

    # 4. MLflow: parent на исполнение, child на кандидата (повтор возобновляет те же run ID).
    tracker = Tracker(ctx)
    parent_id = tracker.parent()
    windows = {w["split"]: w for w in build_windows(ctx.request)}
    tracker.log(parent_id, params={
        "history_days": ctx.request["history_days"], "horizon_days": ctx.request["horizon_days"],
        "observed_from": ctx.request["observed_from"], "observed_until": ctx.request["observed_until"],
        **{f"snapshot.{s}.as_of": windows[s]["as_of"] for s in windows},
        "selection_rule": SELECTION_RULE, "seed": SEED, "n_train": len(y_train), "n_validation": len(y_val),
    })

    experiments, validation_records, prediction_tables = [], [], []
    for item in results:
        child_id = tracker.child(parent_id, item["experiment_id"], item["family"])
        record = {"experiment_id": item["experiment_id"], "role": "candidate", "split": "validation",
                  "group": "all", **item["metrics"]}
        table = _predictions_table(item["experiment_id"], val_keys, y_val, item["probability"], val_slice)
        validation_records.append(record)
        prediction_tables.append(table)
        experiments.append({
            "experiment_id": item["experiment_id"], "family": item["family"], "config": item["config"],
            "resolved_params": item["resolved_params"], "mlflow_run_id": child_id, "status": "FINISHED",
        })
        tracker.log(
            child_id,
            params={"experiment_id": item["experiment_id"], "family": item["family"],
                    "config": json.dumps(item["config"], sort_keys=True, separators=(",", ":")),
                    "seed": SEED, "train_as_of": windows["train"]["as_of"],
                    "validation_as_of": windows["validation"]["as_of"]},
            metrics={f"validation.{k}": v for k, v in item["metrics"].items()
                     if k in {"n", "n_positive", "log_loss", "roc_auc"} and v is not None},
        )
        folder = work / "child" / item["experiment_id"]
        folder.mkdir(parents=True)
        (folder / "config.json").write_text(dumps(item["config"]), encoding="utf-8")
        (folder / "validation_predictions.parquet").write_bytes(_parquet_bytes(table))
        (folder / "validation_metrics.json").write_text(
            dumps({"contract_version": "hw3-temporal-v1", "execution_id": ctx.execution_id, "records": [record]}),
            encoding="utf-8")
        for name in ("config.json", "validation_predictions.parquet", "validation_metrics.json"):
            tracker.artifact(child_id, folder / name)
        if item["experiment_id"] == chosen["experiment_id"]:
            tracker.artifacts(child_id, bundle_dir, "bundle")
        tracker.finish(child_id)

    # 5. Артефакты стадии: S3 и parent run.
    import pyarrow as pa

    common = {"contract_version": "hw3-temporal-v1", "execution_id": ctx.execution_id}
    experiments_doc = {**common, "submission_sha": ctx.request["submission_sha"],
                       "dataset_version": ctx.request["dataset_version"],
                       "input_sha256": ctx.request["input_sha256"], "candidates": experiments}
    metrics_doc = {**common, "records": validation_records}
    chosen_run = next(e["mlflow_run_id"] for e in experiments if e["experiment_id"] == chosen["experiment_id"])
    selected_doc = {
        **common, "submission_sha": ctx.request["submission_sha"], "dataset_version": ctx.request["dataset_version"],
        "input_sha256": ctx.request["input_sha256"], "experiment_id": chosen["experiment_id"],
        "family": chosen["family"], "mlflow_run_id": chosen_run,
        "validation_log_loss": chosen["validation_log_loss"], "p_train": p_train,
        "model_id": manifest["model_id"], "selection_rule": SELECTION_RULE,
    }
    predictions_bytes = _parquet_bytes(pa.concat_tables(prediction_tables))

    prefix = ctx.prefix + "selection/"
    delete_prefix(client, prefix)  # повтор стадии заменяет результат целиком
    put_bytes(client, prefix + "experiments.json", dumps(experiments_doc).encode(), "application/json")
    put_bytes(client, prefix + "validation_predictions.parquet", predictions_bytes)
    put_bytes(client, prefix + "validation_metrics.json", dumps(metrics_doc).encode(), "application/json")
    put_bytes(client, prefix + "selected.json", dumps(selected_doc).encode(), "application/json")
    for path in sorted(bundle_dir.iterdir()):
        put_bytes(client, f"{prefix}bundle/{path.name}", path.read_bytes())

    parent_files = work / "parent"
    parent_files.mkdir()
    (parent_files / "request.json").write_bytes(ctx.request_bytes)
    (parent_files / "experiments.json").write_text(dumps(experiments_doc), encoding="utf-8")
    (parent_files / "selected.json").write_text(dumps(selected_doc), encoding="utf-8")
    (parent_files / "validation_metrics.json").write_text(dumps(metrics_doc), encoding="utf-8")
    for path in sorted(parent_files.iterdir()):
        tracker.artifact(parent_id, path)
    tracker.log(parent_id, metrics={"validation.selected.log_loss": chosen["validation_log_loss"]})

    rows = ", ".join(f"{r['experiment_id']}={r['validation_log_loss']:.6f}" for r in results)
    print(f"validation log loss: {rows}")
    print(f"выбран {chosen['experiment_id']} ({chosen['family']}), model_id {manifest['model_id'][:12]}…, p_train={p_train:.4f}")
