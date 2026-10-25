"""Spark-расчёт временных примеров. Весь расчёт — встроенные функции Spark, без UDF и toPandas."""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from hw3.windows import fmt

TS_FORMAT_SPARK = "yyyy-MM-dd'T'HH:mm:ss"
EXAMPLE_COLUMNS = [
    "customer_id", "as_of", "order_count", "total_amount",
    "average_order_amount", "label", "split",
]


def read_history(spark, path: str) -> DataFrame:
    """CSV журнала: все поля строками (приведение типов — явно ниже)."""
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "true")  # описание товара может быть многострочным
        .option("escape", '"')
        .csv(path)
    )


def positive_purchases(raw: DataFrame) -> DataFrame:
    """Положительная покупка: клиент задан, quantity > 0, unit_price > 0, не отмена (`C`)."""
    return (
        raw.select(
            F.col("invoice_id"),
            F.col("customer_id"),
            F.col("quantity").cast("long").alias("quantity"),
            F.col("unit_price").cast("decimal(20,6)").alias("unit_price"),
            F.to_timestamp(F.col("invoice_at"), TS_FORMAT_SPARK).alias("invoice_at"),
        )
        .where(
            F.col("customer_id").isNotNull()
            & (F.col("customer_id") != "")
            & F.col("invoice_id").isNotNull()
            & ~F.upper(F.col("invoice_id")).startswith("C")
            & (F.col("quantity") > 0)
            & (F.col("unit_price") > 0)
            & F.col("invoice_at").isNotNull()
        )
    )


def _ts(moment):
    return F.to_timestamp(F.lit(fmt(moment)), TS_FORMAT_SPARK)


def average_half_even(total_amount, order_count):
    """total/order_count с округлением half even до копеек (Spark: bround).

    decimal(20,6) / целое даёт в Spark decimal(38,24): 24 знака после запятой, так что
    ничья на третьем знаке не искажается промежуточным округлением; затем bround.
    """
    return F.bround(total_amount / order_count, 2).cast("decimal(20,2)")


def snapshot_examples(positives: DataFrame, window: dict) -> DataFrame:
    """Примеры одного снимка: допустимые клиенты по истории и метка по будущему."""
    invoice_at = F.col("invoice_at")
    history = positives.where(
        (invoice_at >= _ts(window["history_start"])) & (invoice_at < _ts(window["history_end"]))
    )
    features = history.groupBy("customer_id").agg(
        F.countDistinct("invoice_id").cast("long").alias("order_count"),
        F.sum(F.col("quantity").cast("decimal(20,0)") * F.col("unit_price"))
        .cast("decimal(20,6)")
        .alias("total_amount"),
    )
    future = (
        positives.where(
            (invoice_at >= _ts(window["future_start"])) & (invoice_at < _ts(window["future_end"]))
        )
        .select("customer_id")
        .distinct()
        .withColumn("has_future_purchase", F.lit(1))
    )
    joined = features.join(future, on="customer_id", how="left")
    return joined.select(
        F.col("customer_id").cast("string").alias("customer_id"),
        F.lit(window["as_of"]).alias("as_of"),
        F.col("order_count"),
        F.col("total_amount"),
        average_half_even(F.col("total_amount"), F.col("order_count")).alias("average_order_amount"),
        F.coalesce(F.col("has_future_purchase"), F.lit(0)).cast("long").alias("label"),
        F.lit(window["split"]).alias("split"),
    )
