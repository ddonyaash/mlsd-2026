"""Стадия train_select: обучение кандидатов на train, выбор по validation, комплект модели.

Читает только examples/train, examples/validation и config/candidates.json.
Test, сырой журнал и старые результаты не используются.
"""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

import numpy as np

from hw3.common import (
    BUCKET, SPLITS, RunContext, StageError, delete_prefix, put_bytes, read_parquet_prefix, s3_client,
)
from hw3.frames import examples_to_frames, parquet_bytes, predictions_table
from hw3.modeling import (
    SEED, SELECTION_RULE, build_pipeline, checked_lock, dumps, group_metrics, load_candidates,
    resolved_params, select_experiment, write_bundle,
)
from hw3.windows import build_windows, fmt

CANDIDATES_PATH = os.getenv("HW3_CANDIDATES", "/opt/hw3/config/candidates.json")
LOCK_PATH = os.getenv("HW3_REQUIREMENTS_LOCK", "/opt/hw3/requirements.lock")


def _load_split(client, ctx: RunContext, split: str, empty_code: str):
    """Примеры части; пустая или отсутствующая часть — понятный отказ."""
    table = read_parquet_prefix(client, f"{ctx.prefix}examples/{split}/")
    if table is None or table.num_rows == 0:
        raise StageError(empty_code, f"часть {split} пуста или отсутствует")
    return examples_to_frames(table)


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
    if not Path(LOCK_PATH).is_file():
        raise RuntimeError("нет hw3/requirements.lock: сгенерируйте его (команда в README) и закоммитьте")
    lock_text = checked_lock(Path(LOCK_PATH).read_text(encoding="utf-8"))
    manifest = write_bundle(chosen["pipeline"], chosen["family"], bundle_dir, lock_text)

    # 4. MLflow: parent на исполнение, child на кандидата (повтор возобновляет те же run ID).
    tracker = Tracker(ctx)
    parent_id = tracker.parent()
    windows = {w["split"]: w for w in build_windows(ctx.request)}
    run_params = {
        # версия данных и кода, календарь и окна: общие для parent и каждого child
        "contract_version": ctx.request["contract_version"], "execution_id": ctx.execution_id,
        "dataset_version": ctx.request["dataset_version"],
        "input_sha256": ctx.request["input_sha256"], "submission_sha": ctx.request["submission_sha"],
        "history_days": ctx.request["history_days"], "horizon_days": ctx.request["horizon_days"],
        "observed_from": ctx.request["observed_from"], "observed_until": ctx.request["observed_until"],
        "seed": SEED, "n_train": len(y_train), "n_validation": len(y_val),
    }
    for split, w in windows.items():
        run_params[f"snapshot.{split}.as_of"] = w["as_of"]
        run_params[f"{split}_as_of"] = w["as_of"]
        for part in ("history_start", "history_end", "future_start", "future_end"):
            run_params[f"window.{split}.{part}"] = fmt(w[part])
    run_params["snapshots"] = json.dumps(
        [{"as_of": w["as_of"], "split": split} for split, w in windows.items()], sort_keys=True, separators=(",", ":"))
    run_params["windows"] = json.dumps(
        {split: {part: (w[part] if part == "as_of" else fmt(w[part]))
                 for part in ("as_of", "history_start", "history_end", "future_start", "future_end")}
         for split, w in windows.items()}, sort_keys=True, separators=(",", ":"))
    tracker.log(parent_id, params={**run_params, "selection_rule": SELECTION_RULE})

    common = {"contract_version": "hw3-temporal-v1", "execution_id": ctx.execution_id}
    # Каноническая таблица validation-метрик (S3 и parent); в каждый child идёт запись его кандидата.
    validation_records = [
        {"experiment_id": r["experiment_id"], "role": "candidate", "split": "validation", "group": "all", **r["metrics"]}
        for r in results
    ]
    metrics_doc = {**common, "records": validation_records}
    experiments, prediction_tables = [], []
    for item in results:
        child_id = tracker.child(parent_id, item["experiment_id"], item["family"])
        table = predictions_table(item["experiment_id"], val_keys, y_val, item["probability"], val_slice)
        prediction_tables.append(table)
        experiments.append({
            "experiment_id": item["experiment_id"], "family": item["family"], "config": item["config"],
            "resolved_params": item["resolved_params"], "mlflow_run_id": child_id, "status": "FINISHED",
        })
        tracker.log(
            child_id,
            params={**run_params, "experiment_id": item["experiment_id"], "family": item["family"],
                    "config": json.dumps(item["config"], sort_keys=True, separators=(",", ":")),
                    "resolved_params": json.dumps(item["resolved_params"], sort_keys=True, separators=(",", ":")),
                    "preprocessing": json.dumps(item["config"]["preprocessing"], sort_keys=True, separators=(",", ":")),
                    "estimator_params": json.dumps(item["config"]["estimator_params"], sort_keys=True, separators=(",", ":")),
                    **{str(k): json.dumps(v) if isinstance(v, (dict, list)) else v
                       for k, v in item["config"]["estimator_params"].items()},
                    # все параметры каждого шага Pipeline (включая значения по умолчанию): шаг__параметр
                    **{f"{step['name']}__{k}": json.dumps(v) if isinstance(v, (dict, list)) else v
                       for step in item["resolved_params"]["pipeline"] for k, v in step["params"].items()}},
            # Скаляры: только определённые log_loss и roc_auc; шаблон {split}.{role}.{group}.{metric}
            # (как у test.selected.all.log_loss) и короткое имя validation.{metric}.
            metrics={name: v for k, v in item["metrics"].items() if k in {"log_loss", "roc_auc"} and v is not None
                     for name in (f"validation.candidate.all.{k}", f"validation.{k}")},
        )
        folder = work / "child" / item["experiment_id"]
        folder.mkdir(parents=True)
        (folder / "config.json").write_text(dumps(item["config"]), encoding="utf-8")
        (folder / "validation_predictions.parquet").write_bytes(parquet_bytes(table))
        # В child — validation-метрики только своего кандидата (та же форма, что у канонического файла).
        own = [r for r in validation_records if r["experiment_id"] == item["experiment_id"]]
        (folder / "validation_metrics.json").write_text(dumps({**common, "records": own}), encoding="utf-8")
        for name in ("config.json", "validation_predictions.parquet", "validation_metrics.json"):
            tracker.artifact(child_id, folder / name)
        if item["experiment_id"] == chosen["experiment_id"]:
            tracker.artifacts(child_id, bundle_dir, "bundle")
        tracker.finish(child_id)

    # 5. Артефакты стадии: S3 и parent run.
    import pyarrow as pa

    experiments_doc = {**common, "submission_sha": ctx.request["submission_sha"],
                       "dataset_version": ctx.request["dataset_version"],
                       "input_sha256": ctx.request["input_sha256"], "candidates": experiments}
    chosen_run = next(e["mlflow_run_id"] for e in experiments if e["experiment_id"] == chosen["experiment_id"])
    selected_doc = {
        **common, "submission_sha": ctx.request["submission_sha"], "dataset_version": ctx.request["dataset_version"],
        "input_sha256": ctx.request["input_sha256"], "experiment_id": chosen["experiment_id"],
        "family": chosen["family"], "mlflow_run_id": chosen_run,
        "validation_log_loss": chosen["validation_log_loss"], "p_train": p_train,
        "model_id": manifest["model_id"], "selection_rule": SELECTION_RULE,
    }
    predictions_bytes = parquet_bytes(pa.concat_tables(prediction_tables))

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

    rows = ", ".join(f"{r['experiment_id']}={r['validation_log_loss']:.6f}" for r in results)
    print(f"validation log loss: {rows}")
    print(f"выбран {chosen['experiment_id']} ({chosen['family']}), model_id {manifest['model_id'][:12]}…, p_train={p_train:.4f}")
