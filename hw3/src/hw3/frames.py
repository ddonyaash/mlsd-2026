"""Таблицы примеров → признаки float64, метки, срез, ключи; таблица прогнозов."""
from __future__ import annotations

import io

import numpy as np

from hw3.modeling import FEATURES


def examples_to_frames(table):
    """Сортировка по (as_of, customer_id); decimal → float64 ровно один раз.

    Возвращает ключи, признаки (DataFrame из трёх float64-колонок в порядке схемы),
    метки (int64) и признак среза order_count == 1. Пустая таблица допустима.
    """
    import pandas as pd

    frame = table.to_pandas().sort_values(["as_of", "customer_id"], kind="stable").reset_index(drop=True)
    features = pd.DataFrame(
        {name: pd.Series([float(v) for v in frame[name]], dtype="float64") for name, _ in FEATURES}
    )
    keys = frame[["customer_id", "as_of", "split"]]
    return keys, features, frame["label"].astype("int64").to_numpy(), (frame["order_count"].to_numpy() == 1)


def predictions_table(experiment_id: str, keys, y, p, in_slice):
    import pyarrow as pa

    schema = pa.schema([
        ("experiment_id", pa.string()), ("customer_id", pa.string()), ("as_of", pa.string()),
        ("split", pa.string()), ("label", pa.int64()), ("probability", pa.float64()), ("in_slice", pa.bool_()),
    ])
    return pa.table({
        "experiment_id": [experiment_id] * len(y), "customer_id": keys["customer_id"].tolist(),
        "as_of": keys["as_of"].tolist(), "split": keys["split"].tolist(), "label": [int(v) for v in y],
        "probability": [float(v) for v in p], "in_slice": [bool(v) for v in in_slice],
    }, schema=schema)


def parquet_bytes(table) -> bytes:
    import pyarrow.parquet as pq

    sink = io.BytesIO()
    pq.write_table(table, sink)
    return sink.getvalue()
