"""Стадия build_examples: окна и разметка на Spark → examples/{train,validation,test} + manifest."""
from __future__ import annotations

import json
import os
import subprocess
import tempfile

from hw3.common import (
    BUCKET, CONTRACT_VERSION, RunContext, delete_prefix, s3_client,
)
from hw3.windows import build_windows, ensure_observed, fmt

SPARK_APP = "online_retail_training"
SCHEMA = [
    ("customer_id", "string"), ("as_of", "string"), ("order_count", "int64"),
    ("total_amount", "decimal(20,6)"), ("average_order_amount", "decimal(20,2)"),
    ("label", "int64"), ("split", "string"),
]


def spark_command(ctx: RunContext, summary_path: str) -> list[str]:
    return [
        "spark-submit",
        "--master", os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
        "--name", SPARK_APP,
        "--driver-memory", "1g",
        "--executor-memory", "1g",
        "--total-executor-cores", "2",
        "--conf", f"spark.driver.host={os.getenv('SPARK_DRIVER_HOST', 'airflow-scheduler')}",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark_build_examples.py"),
        "--request-path", ctx.request_path,
        "--run-id", ctx.execution_id,
        "--input", f"s3a://{BUCKET}/{ctx.prefix}input/input.csv.gz",
        "--output", f"s3a://{BUCKET}/{ctx.prefix}examples",
        "--summary", summary_path,
    ]


def run(ctx: RunContext) -> None:
    windows = build_windows(ctx.request)
    ensure_observed(ctx.request, windows)  # INCOMPLETE_OBSERVATION: до всякой работы и публикации

    client = s3_client()
    # Повтор стадии заменяет результат: прежние части (в том числе чужие хвосты) уходят.
    delete_prefix(client, ctx.prefix + "examples/")

    with tempfile.TemporaryDirectory() as tmp:
        summary_path = os.path.join(tmp, "summary.json")
        completed = subprocess.run(
            spark_command(ctx, summary_path), check=False,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        # Вывод Spark попадает в лог задачи Airflow (последние строки: полный лог велик).
        print("\n".join((completed.stdout or "").splitlines()[-80:]))
        if completed.returncode:
            raise RuntimeError(f"spark-submit завершился с кодом {completed.returncode}")
        with open(summary_path, encoding="utf-8") as stream:
            sizes = {item["split"]: item for item in json.load(stream)}

    # S3A может оставить нулевые «каталоги» (ключи, оканчивающиеся на `/`): это не результат.
    keys = [
        item["Key"]
        for page in client.get_paginator("list_objects_v2").paginate(
            Bucket=BUCKET, Prefix=ctx.prefix + "examples/"
        )
        for item in page.get("Contents", [])
    ]
    for key in keys:
        # ключи-«каталоги» и служебные маркеры Spark (_SUCCESS) результатом не являются
        if key.endswith("/") or key.endswith("/_SUCCESS"):
            client.delete_object(Bucket=BUCKET, Key=key)
    for window in windows:
        part = f"{ctx.prefix}examples/{window['split']}/"
        if not any(k.startswith(part) and k.endswith(".parquet") for k in keys):
            raise RuntimeError(f"нет Parquet-файла для части {window['split']}")

    manifest = {
        "contract_version": CONTRACT_VERSION,
        "execution_id": ctx.execution_id,
        "dataset_version": ctx.request["dataset_version"],
        "input_sha256": ctx.request["input_sha256"],
        "observed_from": ctx.request["observed_from"],
        "observed_until": ctx.request["observed_until"],
        "history_days": ctx.request["history_days"],
        "horizon_days": ctx.request["horizon_days"],
        "schema": [{"name": n, "type": t} for n, t in SCHEMA],
        "snapshots": [
            {
                "split": w["split"], "as_of": w["as_of"],
                "history_start": fmt(w["history_start"]), "history_end": fmt(w["history_end"]),
                "future_start": fmt(w["future_start"]), "future_end": fmt(w["future_end"]),
                "n": sizes[w["split"]]["n"], "n_positive": sizes[w["split"]]["n_positive"],
            }
            for w in windows
        ],
    }
    client.put_object(
        Bucket=BUCKET, Key=ctx.prefix + "examples/manifest.json",
        Body=json.dumps(manifest, sort_keys=True, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )
    print({k: v["n"] for k, v in sizes.items()}, "примеров по частям")
