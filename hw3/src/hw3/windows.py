"""Окна снимков: чистая Python-логика без Spark (границы полуоткрытые, календарные дни)."""
from __future__ import annotations

from datetime import datetime, timedelta

from hw3.common import TS_FORMAT, StageError, parse_ts


def fmt(moment: datetime) -> str:
    return moment.strftime(TS_FORMAT)


def build_windows(request: dict) -> list[dict]:
    """Для каждого снимка: история [t-history_days, t), будущее [t, t+horizon_days)."""
    history = timedelta(days=request["history_days"])
    horizon = timedelta(days=request["horizon_days"])
    windows = []
    for snapshot in request["snapshots"]:
        as_of = parse_ts(snapshot["as_of"], "as_of")
        windows.append(
            {
                "split": snapshot["split"],
                "as_of": snapshot["as_of"],
                "history_start": as_of - history,
                "history_end": as_of,
                "future_start": as_of,
                "future_end": as_of + horizon,
            }
        )
    return windows


def ensure_observed(request: dict, windows: list[dict]) -> None:
    """Любое окно должно лежать внутри [observed_from, observed_until)."""
    start = parse_ts(request["observed_from"], "observed_from")
    end = parse_ts(request["observed_until"], "observed_until")
    for window in windows:
        if window["history_start"] < start or window["future_end"] > end:
            raise StageError(
                "INCOMPLETE_OBSERVATION",
                f"окна снимка {window['split']} ({window['as_of']}) выходят за период наблюдения",
            )
