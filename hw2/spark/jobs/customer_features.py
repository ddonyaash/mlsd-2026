"""Расчёт клиентских признаков Online Retail II в Spark.

Читает CSV из S3, считает признаки, пишет Parquet в S3 (режим overwrite).
"""
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

APP_NAME = "online_retail_features"
BUCKET = os.getenv("S3_BUCKET", "hw2")
INPUT_PATH = f"s3a://{BUCKET}/input/sample.csv"
OUTPUT_PATH = f"s3a://{BUCKET}/features/"

COLUMNS = [
    "invoice_id", "stock_code", "description", "quantity",
    "invoice_at", "unit_price", "customer_id", "country",
]


def compute_features(raw: DataFrame) -> DataFrame:
    """customer_id, order_count, total_amount, average_order_amount."""
    df = (
        raw.select(
            F.trim(F.col("invoice_id")).alias("invoice_id"),
            F.trim(F.col("customer_id")).alias("customer_id"),
            F.col("quantity").cast("long").alias("quantity"),
            F.col("unit_price").cast("decimal(20,6)").alias("unit_price"),
        )
        .where(F.col("customer_id").isNotNull() & (F.col("customer_id") != ""))
        .where(F.col("invoice_id").isNotNull() & (F.col("invoice_id") != ""))
        .where(~F.upper(F.col("invoice_id")).startswith("C"))
        .where((F.col("quantity") > 0) & (F.col("unit_price") > 0))
    )
    aggregated = df.groupBy("customer_id").agg(
        F.countDistinct("invoice_id").alias("order_count"),
        F.sum(F.col("quantity").cast("decimal(20,0)") * F.col("unit_price"))
        .cast("decimal(20,6)")
        .alias("total_amount"),
    )
    return aggregated.select(
        F.col("customer_id").cast("string").alias("customer_id"),
        F.col("order_count").cast("long").alias("order_count"),
        F.col("total_amount"),
        F.bround(F.col("total_amount") / F.col("order_count"), 2)
        .cast("decimal(20,2)")
        .alias("average_order_amount"),
    )


def build_session() -> SparkSession:
    endpoint = os.getenv("S3_ENDPOINT", "http://seaweedfs:8333")
    return (
        SparkSession.builder.appName(APP_NAME)
        .master(os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"))
        .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "airflow-scheduler"))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.memory", "768m")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "1")
        .config("spark.cores.max", "2")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("S3_ACCESS_KEY", "hw2-local"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("S3_SECRET_KEY", "hw2-local-only"))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .getOrCreate()
    )


def main() -> int:
    spark = build_session()
    try:
        raw = (
            spark.read.option("header", "true")
            .option("inferSchema", "false")
            .option("multiLine", "true")
            .option("escape", '"')
            .csv(INPUT_PATH)
            .select(*COLUMNS)
        )
        features = compute_features(raw)
        # overwrite удаляет старые части Parquet, поэтому повторный запуск не накапливает данные
        features.coalesce(1).write.mode("overwrite").parquet(OUTPUT_PATH)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
