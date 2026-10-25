"""Spark-приложение online_retail_training: журнал → временные примеры (Parquet).

Запускается через spark-submit из стадии build_examples; весь расчёт — в Spark.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

APP_NAME = "online_retail_training"


def build_session(master: str | None):
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(APP_NAME)
        .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "localhost"))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.sql.session.timeZone", "UTC")  # время источника без пояса: не сдвигаем
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://seaweedfs:8333"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("S3_ACCESS_KEY", "local-hw3"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("S3_SECRET_KEY", "local-hw3-only"))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.directory.marker.retention", "delete")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
    )
    if master:
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--request-path", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True, help="каталог examples/ (s3a:// или локальный)")
    parser.add_argument("--summary", required=True, help="локальный JSON с размерами частей")
    parser.add_argument("--master", default=None)
    args = parser.parse_args(argv)

    from pyspark.sql import functions as F

    from hw3.common import load_context
    from hw3.examples_spark import positive_purchases, read_history, snapshot_examples
    from hw3.windows import build_windows

    ctx = load_context(args.request_path, args.run_id)
    windows = build_windows(ctx.request)
    spark = build_session(args.master)
    summary = []
    try:
        positives = positive_purchases(read_history(spark, args.input)).cache()
        for window in windows:
            frame = snapshot_examples(positives, window).cache()
            stats = frame.agg(
                F.count(F.lit(1)).alias("n"), F.coalesce(F.sum("label"), F.lit(0)).alias("n_positive")
            ).first()
            # coalesce(1): примеры малы; повторный запуск заменяет каталог целиком (overwrite).
            frame.coalesce(1).write.mode("overwrite").parquet(f"{args.output.rstrip('/')}/{window['split']}")
            summary.append(
                {"split": window["split"], "as_of": window["as_of"],
                 "n": int(stats["n"]), "n_positive": int(stats["n_positive"])}
            )
            frame.unpersist()
    finally:
        spark.stop()
    with open(args.summary, "w", encoding="utf-8") as stream:
        json.dump(summary, stream, sort_keys=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
