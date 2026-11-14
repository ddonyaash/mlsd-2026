"""Расчёт восьми признаков HW4 на пару (client_id, as_of) — pandas-реализация.

Покупка: строка с quantity>0 и unit_price>0. Отмена: invoice_id начинается на 'C'
(без учёта регистра). Популяция снимка — клиенты с хотя бы одним событием
(покупка или отмена) строго до as_of. days_since_last_order считается по всей
истории до as_of (без ограничения окном); остальные признаки — в окнах
90/30 дней [as_of-N, as_of).
"""
from __future__ import annotations

import gzip
from datetime import datetime, timedelta
from decimal import ROUND_HALF_EVEN, Decimal

import pandas as pd

TS_FORMAT = "%Y-%m-%dT%H:%M:%S"


def load_history(path) -> pd.DataFrame:
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        frame = pd.read_csv(stream, dtype={"invoice_id": str, "stock_code": str, "customer_id": str})
    frame["invoice_at"] = pd.to_datetime(frame["invoice_at"], format=TS_FORMAT)
    frame["quantity"] = frame["quantity"].astype(int)
    frame["unit_price"] = frame["unit_price"].astype(float)
    frame = frame[frame["customer_id"].notna() & (frame["customer_id"].astype(str).str.len() > 0)]
    frame["is_cancel"] = frame["invoice_id"].astype(str).str.upper().str.startswith("C")
    # Покупка и отмена — взаимоисключающие категории: строка отмены с
    # quantity>0/unit_price>0 (как в игрушечной фикстуре) не должна также
    # считаться покупкой.
    frame["is_purchase"] = (frame["quantity"] > 0) & (frame["unit_price"] > 0) & ~frame["is_cancel"]
    frame["amount"] = frame["quantity"] * frame["unit_price"]
    return frame


def _round2(value: float) -> str:
    return str(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN))


def _round6(value: float) -> str:
    return str(Decimal(str(value)).quantize(Decimal("0.000001"), rounding=ROUND_HALF_EVEN))


def features_for_snapshot(
    history: pd.DataFrame, as_of: datetime, history_days: int = 90, short_days: int = 30
) -> dict[str, dict]:
    """Возвращает {client_id: {feature_name: value}} для всех клиентов с событием до as_of."""
    before = history[history["invoice_at"] < as_of]
    population = before["customer_id"].unique()

    win90 = history[(history["invoice_at"] >= as_of - timedelta(days=history_days)) & (history["invoice_at"] < as_of)]
    win30 = history[(history["invoice_at"] >= as_of - timedelta(days=short_days)) & (history["invoice_at"] < as_of)]

    purch90 = win90[win90["is_purchase"]]
    cancel90 = win90[win90["is_cancel"]]
    purch30 = win30[win30["is_purchase"]]
    last_purchase = before[before["is_purchase"]].groupby("customer_id")["invoice_at"].max()

    order_count_90 = purch90.groupby("customer_id").size()
    total_90 = purch90.groupby("customer_id")["amount"].sum()
    distinct_90 = purch90.groupby("customer_id")["stock_code"].nunique()
    cancel_count_90 = cancel90.groupby("customer_id").size()
    order_count_30 = purch30.groupby("customer_id").size()
    total_30 = purch30.groupby("customer_id")["amount"].sum()

    as_of_date = as_of.date()
    result: dict[str, dict] = {}
    for client in population:
        oc90 = int(order_count_90.get(client, 0))
        t90 = float(total_90.get(client, 0.0))
        d90 = int(distinct_90.get(client, 0))
        c90 = int(cancel_count_90.get(client, 0))
        oc30 = int(order_count_30.get(client, 0))
        t30 = float(total_30.get(client, 0.0))
        avg90 = 0.0 if oc90 == 0 else t90 / oc90
        denom = oc90 + c90
        rr90 = 0.0 if denom == 0 else c90 / denom
        last = last_purchase.get(client)
        days_since = -1 if last is None or pd.isna(last) else (as_of_date - last.date()).days
        result[str(client)] = {
            "order_count_90d": oc90,
            "total_amount_90d": _round6(t90),
            "average_order_amount_90d": _round2(avg90),
            "days_since_last_order": int(days_since),
            "distinct_stock_codes_90d": d90,
            "return_rate_90d": _round6(rr90),
            "order_count_30d": oc30,
            "total_amount_30d": _round6(t30),
        }
    return result


def label_for_snapshot(history: pd.DataFrame, as_of: datetime, horizon_days: int = 30) -> set[str]:
    """Клиенты, совершившие покупку в [as_of, as_of+horizon_days) — цель для обучения."""
    until = as_of + timedelta(days=horizon_days)
    future = history[
        (history["invoice_at"] >= as_of) & (history["invoice_at"] < until) & history["is_purchase"]
    ]
    return {str(client) for client in future["customer_id"].unique()}
