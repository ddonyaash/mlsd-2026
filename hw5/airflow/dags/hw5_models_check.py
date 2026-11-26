"""Служебный DAG HW5: сверка предоставленных моделей с manifest.json.

В HW5 обучения нет (TECHNICAL.md §1): модели models/<name>/<version>/
регистрируются в MLflow в airflow-init (python -m hw5.register /models).
DAG только перепроверяет SHA-256 артефактов по запросу (schedule=None).
"""
from __future__ import annotations

import sys
from datetime import datetime

sys.path.insert(0, "/opt/hw5/src")

from airflow import DAG  # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402


def _verify_models() -> None:
    from pathlib import Path

    from hw5.register import verify, version_dirs

    for name, version, version_dir in version_dirs(Path("/models")):
        verify(version_dir)
        print(f"{name} v{version}: manifest ok")


with DAG(
    dag_id="hw5_models_check",
    schedule=None,
    catchup=False,
    start_date=datetime(2026, 1, 1),
    default_args={"retries": 0},
) as dag:
    PythonOperator(task_id="verify_models", python_callable=_verify_models)
