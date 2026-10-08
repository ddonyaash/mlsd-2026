"""DAG online_retail_features: CSV -> S3 -> Spark -> Parquet в S3 -> Redis."""
import csv
import io
import json
import os
from datetime import datetime
from decimal import Decimal

import boto3
import pyarrow.parquet as pq
import redis
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from botocore.client import Config

DATASET_PATH = os.getenv("DATASET_PATH", "/opt/airflow/data/sample.csv")
BUCKET = os.getenv("S3_BUCKET", "hw2")
INPUT_KEY = "input/sample.csv"
FEATURES_PREFIX = "features/"
REDIS_PREFIX = "hw2:customer:"
EXPECTED_HEADER = [
    "invoice_id", "stock_code", "description", "quantity",
    "invoice_at", "unit_price", "customer_id", "country",
]


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"),
        aws_access_key_id=os.getenv("S3_ACCESS_KEY", "hw2-local"),
        aws_secret_access_key=os.getenv("S3_SECRET_KEY", "hw2-local-only"),
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )


def get_dataset() -> dict:
    """Читает входной CSV, проверяет заголовок и считает строки."""
    with open(DATASET_PATH, newline="", encoding="utf-8") as stream:
        reader = csv.reader(stream)
        header = next(reader)
        if header != EXPECTED_HEADER:
            raise ValueError(f"Неожиданный заголовок CSV: {header}")
        rows = sum(1 for _ in reader)
    size = os.path.getsize(DATASET_PATH)
    print(f"{DATASET_PATH}: {rows} строк, {size} байт")
    return {"path": DATASET_PATH, "rows": rows, "size": size}


def put_dataset(ti) -> None:
    """Кладёт CSV в s3://hw2/input/sample.csv."""
    info = ti.xcom_pull(task_ids="get_dataset")
    client = s3_client()
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if BUCKET not in existing:
        client.create_bucket(Bucket=BUCKET)
    client.upload_file(info["path"], BUCKET, INPUT_KEY)
    head = client.head_object(Bucket=BUCKET, Key=INPUT_KEY)
    if head["ContentLength"] != info["size"]:
        raise RuntimeError("Размер CSV в S3 не совпадает с исходным")
    print(f"s3://{BUCKET}/{INPUT_KEY}: {head['ContentLength']} байт")


def load_features() -> None:
    """Читает Parquet из S3 и заменяет признаки в Redis."""
    client = s3_client()
    keys = [
        item["Key"]
        for page in client.get_paginator("list_objects_v2").paginate(
            Bucket=BUCKET, Prefix=FEATURES_PREFIX
        )
        for item in page.get("Contents", [])
        if item["Key"].endswith(".parquet")
    ]
    if not keys:
        raise RuntimeError("В S3 нет Parquet-файлов с признаками")

    records = {}
    for key in keys:
        body = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        for row in pq.read_table(io.BytesIO(body)).to_pylist():
            records[row["customer_id"]] = {
                "customer_id": row["customer_id"],
                "order_count": int(row["order_count"]),
                "total_amount": format(Decimal(row["total_amount"]), "f"),
                "average_order_amount": format(Decimal(row["average_order_amount"]), "f"),
            }

    store = redis.Redis(host=os.getenv("REDIS_HOST", "redis"), port=6379, decode_responses=True)
    new_keys = {REDIS_PREFIX + customer for customer in records}
    pipe = store.pipeline()
    for customer, value in records.items():
        pipe.set(REDIS_PREFIX + customer, json.dumps(value))
    pipe.execute()
    stale = [key for key in store.scan_iter(REDIS_PREFIX + "*") if key not in new_keys]
    if stale:
        store.delete(*stale)
    print(f"Redis: записано {len(records)} клиентов, удалено устаревших {len(stale)}")


with DAG(
    dag_id="online_retail_features",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["hw2"],
) as dag:
    t_get = PythonOperator(task_id="get_dataset", python_callable=get_dataset)
    t_put = PythonOperator(task_id="put_dataset", python_callable=put_dataset)
    t_spark = BashOperator(
        task_id="features_engineering",
        bash_command=(
            "spark-submit --master spark://spark-master:7077 "
            "--name online_retail_features /opt/spark-jobs/customer_features.py"
        ),
    )
    t_load = PythonOperator(task_id="load_features", python_callable=load_features)

    t_get >> t_put >> t_spark >> t_load
