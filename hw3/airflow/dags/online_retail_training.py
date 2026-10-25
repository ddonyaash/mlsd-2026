"""DAG online_retail_training: stage_input → build_examples → train_select → evaluate → publish."""
from datetime import datetime

from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.python import PythonOperator

from hw3.airflow_tasks import STAGES, run_stage

with DAG(
    dag_id="online_retail_training",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0},
    tags=["hw3"],
) as dag:
    chain(
        *[
            PythonOperator(task_id=name, python_callable=run_stage, op_kwargs={"stage": name})
            for name in STAGES
        ]
    )
