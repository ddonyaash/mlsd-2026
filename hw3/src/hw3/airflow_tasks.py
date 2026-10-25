"""Точка входа для задач DAG: читает запрос, вызывает стадию, оформляет отказ."""
from __future__ import annotations

import importlib

STAGES = ("stage_input", "build_examples", "train_select", "evaluate", "publish")


def run_stage(stage: str, **context) -> None:
    from airflow.exceptions import AirflowFailException

    from hw3.common import StageError, load_context, record_failure, s3_client

    conf = context["dag_run"].conf or {}
    run_id = context["run_id"]
    try:
        ctx = load_context(conf.get("request_path"), run_id)
        ctx.export_env()
        try:
            importlib.import_module(f"hw3.{stage}").run(ctx)
        except StageError as error:
            try:
                record_failure(s3_client(), ctx.execution_id, stage, error)
            except Exception as write_error:  # noqa: BLE001 - отказ важнее записи о нём
                print(f"не удалось записать error_code в S3: {write_error!r}")
            raise
    except StageError as error:
        raise AirflowFailException(str(error)) from error
