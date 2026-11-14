"""DAG обучения моделей HW4: hw4-logistic и hw4-boosting.

schedule="@once": scheduler сам запускает DAG ровно один раз, как только
его увидит (ручной trigger из airflow-init не работает — DAG ещё не в базе).
feature-build/feature-loader для СЕРВИНГА признаков — отдельные одноразовые
compose-сервисы, не часть этого DAG (см. offline/feature-build, offline/feature-loader).
"""
from __future__ import annotations

import sys
from datetime import datetime

sys.path.insert(0, "/opt/hw4/src")

from airflow import DAG  # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402


def _init_schema() -> None:
    from hw4.common import ensure_schema

    ensure_schema()


def _train(model_name: str, kind: str) -> None:
    from hw4.train import train_and_register

    version = train_and_register(model_name, kind)
    print(f"{model_name}: зарегистрирована версия {version}")


def _activate_default() -> None:
    from hw4.common import pg_connect
    from mlflow.tracking import MlflowClient

    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("SELECT 1 FROM hw4.active_model LIMIT 1")
            if cur.fetchone() is not None:
                return  # активная версия уже выбрана (например, через /admin/activate)
            client = MlflowClient()
            versions = client.search_model_versions("name='hw4-logistic'")
            if not versions:
                return
            version = max(versions, key=lambda item: int(item.version)).version
            cur.execute(
                "INSERT INTO hw4.active_model (model_name, model_version, activation_id, state_id) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (activation_id) DO NOTHING",
                ("hw4-logistic", version, "startup", "startup-0001"),
            )
    finally:
        conn.close()


with DAG(
    dag_id="hw4_training",
    schedule="@once",
    catchup=False,
    max_active_runs=1,
    start_date=datetime(2026, 1, 1),
    default_args={"retries": 1},
) as dag:
    init_schema = PythonOperator(task_id="init_schema", python_callable=_init_schema)
    train_logistic = PythonOperator(
        task_id="train_logistic",
        python_callable=_train,
        op_kwargs={"model_name": "hw4-logistic", "kind": "logistic"},
    )
    train_boosting = PythonOperator(
        task_id="train_boosting",
        python_callable=_train,
        op_kwargs={"model_name": "hw4-boosting", "kind": "boosting"},
    )
    activate_default = PythonOperator(task_id="activate_default", python_callable=_activate_default)

    init_schema >> [train_logistic, train_boosting] >> activate_default
