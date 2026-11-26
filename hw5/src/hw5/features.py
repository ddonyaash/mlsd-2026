"""Восемь признаков HW5 (TECHNICAL.md §3.2) — общий код офлайн-пути и потока.

Классификация строки (§3.1, §4):
- покупка — invoice_id не начинается с 'C' (без учёта регистра), quantity > 0, unit_price > 0;
- отмена  — invoice_id начинается с 'C', quantity != 0, unit_price != 0;
- остальное (нулевые quantity/цена) — ни покупка, ни отмена, в агрегаты не входит.

Окна по дню события: 90d = [as_of-90, as_of), 30d = [as_of-30, as_of).
Заказы и отмены считаются по различным invoice_id; заказ остаётся в окне,
пока в окне есть хотя бы одна его строка. Деньги — точный Decimal, half-even.
"""
from __future__ import annotations

from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, Decimal, localcontext
from typing import Iterable

PURCHASE = "purchase"
CANCEL = "cancel"
OTHER = "other"

FEATURE_NAMES = (
    "order_count_90d",
    "total_amount_90d",
    "average_order_amount_90d",
    "days_since_last_order",
    "distinct_stock_codes_90d",
    "return_rate_90d",
    "order_count_30d",
    "total_amount_30d",
)
INT_FEATURES = frozenset(
    {"order_count_90d", "days_since_last_order", "distinct_stock_codes_90d", "order_count_30d"}
)

Q6 = Decimal("0.000001")
Q2 = Decimal("0.01")
ZERO = Decimal(0)


def classify(invoice_id: str, quantity: int, unit_price: Decimal) -> str:
    if str(invoice_id).upper().startswith("C"):
        return CANCEL if quantity != 0 and unit_price != 0 else OTHER
    return PURCHASE if quantity > 0 and unit_price > 0 else OTHER


def fmt6(value: Decimal) -> str:
    return str(value.quantize(Q6, rounding=ROUND_HALF_EVEN))


def compute(
    rows: Iterable[tuple],
    as_of: date,
    history_days: int = 90,
    short_days: int = 30,
) -> dict:
    """rows — строки одного клиента: (invoice_id, stock_code, quantity, unit_price: Decimal, day: date, kind).

    Возвращает восемь признаков: целые — int, денежные/доли — decimal-строки.
    """
    start90 = as_of - timedelta(days=history_days)
    start30 = as_of - timedelta(days=short_days)
    purchases90: set[str] = set()
    cancels90: set[str] = set()
    purchases30: set[str] = set()
    codes90: set[str] = set()
    total90 = ZERO
    total30 = ZERO
    last_purchase: date | None = None
    for invoice_id, stock_code, quantity, unit_price, day, kind in rows:
        if day >= as_of:
            continue
        if kind == PURCHASE:
            if last_purchase is None or day > last_purchase:
                last_purchase = day
            if day >= start90:
                amount = Decimal(quantity) * unit_price
                purchases90.add(invoice_id)
                codes90.add(stock_code)
                total90 += amount
                if day >= start30:
                    purchases30.add(invoice_id)
                    total30 += amount
        elif kind == CANCEL and day >= start90:
            cancels90.add(invoice_id)

    orders90 = len(purchases90)
    with localcontext() as ctx:
        ctx.prec = 80
        if orders90:
            average = (total90 / Decimal(orders90)).quantize(Q2, rounding=ROUND_HALF_EVEN)
        else:
            average = Decimal("0.00")
        denominator = orders90 + len(cancels90)
        if denominator:
            return_rate = (Decimal(len(cancels90)) / Decimal(denominator)).quantize(Q6, rounding=ROUND_HALF_EVEN)
        else:
            return_rate = ZERO.quantize(Q6)
    return {
        "order_count_90d": orders90,
        "total_amount_90d": fmt6(total90),
        "average_order_amount_90d": str(average),
        "days_since_last_order": -1 if last_purchase is None else (as_of - last_purchase).days,
        "distinct_stock_codes_90d": len(codes90),
        "return_rate_90d": str(return_rate),
        "order_count_30d": len(purchases30),
        "total_amount_30d": fmt6(total30),
    }
