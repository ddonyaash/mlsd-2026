"""Офлайн-путь HW4 в HW5: признаки снимков из history.csv.gz (TECHNICAL.md §3).

Популяция снимка — клиенты с хотя бы одной покупкой или отменой строго до
as_of (нулевые/непокупочные строки и пустой customer_id не считаются).
Расчёт — тот же модуль hw5.features, что и в потоке.
"""
from __future__ import annotations

import csv
import gzip
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal

from hw5.features import CANCEL, PURCHASE, classify, compute

TS_FORMAT = "%Y-%m-%dT%H:%M:%S"


def load_history(path) -> dict[str, list[tuple]]:
    """{customer_id: [(invoice_id, stock_code, quantity, unit_price, day, kind), ...]}"""
    by_client: dict[str, list[tuple]] = defaultdict(list)
    with gzip.open(path, "rt", encoding="utf-8", newline="") as stream:
        for row in csv.DictReader(stream):
            customer_id = row["customer_id"]
            if not customer_id:
                continue
            quantity = int(row["quantity"])
            unit_price = Decimal(row["unit_price"])
            day = datetime.strptime(row["invoice_at"], TS_FORMAT).date()
            kind = classify(row["invoice_id"], quantity, unit_price)
            by_client[customer_id].append(
                (row["invoice_id"], row["stock_code"], quantity, unit_price, day, kind)
            )
    return by_client


def features_for_snapshot(history: dict[str, list[tuple]], as_of: date) -> dict[str, dict]:
    result: dict[str, dict] = {}
    for client_id, rows in history.items():
        if not any(kind in (PURCHASE, CANCEL) and day < as_of for *_, day, kind in rows):
            continue
        result[client_id] = compute(rows, as_of)
    return result
