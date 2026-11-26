"""Мониторинг данных HW5 (TECHNICAL.md §11): отчёт и алерты.

Общая библиотека: monitor строит отчёт и оценивает алерты при каждом чтении,
stream-worker вызывает оценку при успешном POST /admin/time (до ответа).
Оценка сериализуется advisory-блокировкой Postgres, поэтому два процесса не
откроют один и тот же алерт дважды.
"""
from __future__ import annotations

import math
from datetime import date, timedelta
from fractions import Fraction

from hw5.common import EVENTS_STREAM, GROUP, REQUESTS_STREAM, iso_utc

DRIFT_THRESHOLD = Fraction(1, 5)
MIN_OBSERVATIONS = 200
STREAM_LAG_SECONDS = 120
HORIZON_DAYS = 30
HISTORY_DAYS = 90
ALERT_LOCK = 52_011

COUNTER_FIELDS = (
    "received_total",
    "invalid_events",
    "conflicts",
    "closed_past_rejected",
    "duplicates",
    "unattributed",
    "attributed_new",
    "requests_invalid",
    "requests_conflict",
    "non_purchase_rows",
    "cancellations",
    "predictions_written",
    "window_received",
    "window_invalid",
)


# ---------------------------------------------------------------- состояние

def read_clock(cur) -> dict:
    cur.execute("SELECT now, closed_until, observed_until, reference_until FROM hw5.clock WHERE id = 1")
    row = cur.fetchone()
    return {"now": row[0], "closed_until": row[1], "observed_until": row[2], "reference_until": row[3]}


def read_counters(cur) -> dict:
    cur.execute("SELECT " + ", ".join(COUNTER_FIELDS) + " FROM hw5.counters WHERE id = 1")
    row = cur.fetchone()
    return {name: int(value) for name, value in zip(COUNTER_FIELDS, row)}


def stream_health(store) -> dict:
    """XPENDING по обоим потокам; idle — максимум по неподтверждённым записям."""
    pending = {}
    oldest_ms = 0
    for stream, field in ((EVENTS_STREAM, "events_pending"), (REQUESTS_STREAM, "requests_pending")):
        try:
            summary = store.xpending(stream, GROUP)
            count = int(summary.get("pending", 0) or 0)
        except Exception:  # noqa: BLE001 - потока/группы ещё нет
            count = 0
        pending[field] = count
        if count:
            entries = store.xpending_range(stream, GROUP, min="-", max="+", count=max(count, 1))
            for entry in entries:
                oldest_ms = max(oldest_ms, int(entry.get("time_since_delivered", 0) or 0))
    pending["oldest_pending_idle_seconds"] = round(oldest_ms / 1000.0, 3) if oldest_ms else 0
    return pending


# ---------------------------------------------------------------- сдвиг

def _bin(order_count: int) -> int:
    if order_count <= 0:
        return 0
    if order_count == 1:
        return 1
    if order_count <= 3:
        return 2
    if order_count <= 7:
        return 3
    return 4


def distribution(cur, at: date) -> tuple[int, list[int]]:
    """Популяция сдвига: клиенты с приписанным принятым событием строго до at (§11)."""
    cur.execute(
        """
        SELECT COUNT(DISTINCT invoice_id) FILTER (WHERE kind = 'purchase' AND day >= %s)
        FROM hw5.events
        WHERE customer_id <> '' AND day < %s
        GROUP BY customer_id
        """,
        (at - timedelta(days=HISTORY_DAYS), at),
    )
    counts = [0, 0, 0, 0, 0]
    for (order_count,) in cur.fetchall():
        counts[_bin(int(order_count or 0))] += 1
    return sum(counts), counts


def drift_block(cur, clock: dict) -> dict:
    reference_until = clock["reference_until"]
    frozen = clock["closed_until"] >= reference_until
    ref_n, ref_counts = distribution(cur, reference_until)
    cur_n, cur_counts = distribution(cur, clock["now"])

    def shares(counts: list[int], n: int) -> list[Fraction]:
        return [Fraction(c, n) for c in counts] if n else [Fraction(0)] * 5

    ref_shares = shares(ref_counts, ref_n)
    cur_shares = shares(cur_counts, cur_n)
    statistic = None
    if ref_n and cur_n:
        statistic = Fraction(1, 2) * sum(abs(p - q) for p, q in zip(cur_shares, ref_shares))
    if statistic is None or ref_n < MIN_OBSERVATIONS or cur_n < MIN_OBSERVATIONS:
        status = "insufficient_data"
    elif frozen and statistic >= DRIFT_THRESHOLD:
        status = "drift"
    else:
        status = "ok"
    return {
        "status": status,
        "statistic": None if statistic is None else float(statistic),
        "threshold": float(DRIFT_THRESHOLD),
        "min_observations": MIN_OBSERVATIONS,
        "reference": {
            "from": (reference_until - timedelta(days=HISTORY_DAYS)).isoformat(),
            "until": reference_until.isoformat(),
            "n": ref_n,
            "bins": [float(x) for x in ref_shares],
            "frozen": frozen,
        },
        "current": {"n": cur_n, "bins": [float(x) for x in cur_shares]},
        "_alert": frozen and statistic is not None and statistic >= DRIFT_THRESHOLD
        and ref_n >= MIN_OBSERVATIONS and cur_n >= MIN_OBSERVATIONS,
    }


# ---------------------------------------------------------------- прогнозы, метки, качество

def _histogram(probabilities: list[float]) -> list[int]:
    bins = [0, 0, 0, 0, 0]
    for p in probabilities:
        if p < 0.2:
            bins[0] += 1
        elif p < 0.4:
            bins[1] += 1
        elif p < 0.6:
            bins[2] += 1
        elif p < 0.8:
            bins[3] += 1
        else:
            bins[4] += 1
    return bins


def predictions_block(cur) -> dict:
    cur.execute("SELECT status, model_name, model_version, probability FROM hw5.predictions")
    rows = cur.fetchall()
    by_version: dict = {}
    for status, name, version, probability in rows:
        if status != "ok":
            continue
        by_version.setdefault(name, {}).setdefault(version, []).append(float(probability))
    return {
        "total": len(rows),
        "ok": sum(1 for row in rows if row[0] == "ok"),
        "no_history": sum(1 for row in rows if row[0] == "no_history"),
        "by_version": {
            name: {
                version: {
                    "count": len(values),
                    "mean_probability": sum(values) / len(values),
                    "histogram": _histogram(values),
                }
                for version, values in versions.items()
            }
            for name, versions in by_version.items()
        },
    }


def log_loss(labels: list[int], probabilities: list[float]) -> float:
    eps = 1e-12
    total = 0.0
    for y, p in zip(labels, probabilities):
        p = min(max(p, eps), 1 - eps)
        total += -(y * math.log(p) + (1 - y) * math.log(1 - p))
    return total / len(labels)


def roc_auc(labels: list[int], probabilities: list[float]) -> float:
    positives = [p for y, p in zip(labels, probabilities) if y == 1]
    negatives = [p for y, p in zip(labels, probabilities) if y == 0]
    score = 0.0
    for p in positives:
        for q in negatives:
            if p > q:
                score += 1.0
            elif p == q:
                score += 0.5
    return score / (len(positives) * len(negatives))


def labels_and_quality(cur, clock: dict) -> tuple[dict, dict]:
    """Метка зрелая, только если now >= t+30 и closed_until >= t+30 (§11)."""
    cur.execute(
        """
        SELECT p.model_name, p.model_version, p.probability, p.as_of,
               EXISTS (
                   SELECT 1 FROM hw5.events e
                   WHERE e.customer_id = p.client_id AND e.kind = 'purchase'
                     AND e.day >= p.as_of AND e.day < p.as_of + %s
               )
        FROM hw5.predictions p
        WHERE p.status = 'ok'
        """,
        (HORIZON_DAYS,),
    )
    matured = 0
    immature = 0
    groups: dict = {}
    for name, version, probability, as_of, label in cur.fetchall():
        horizon = as_of + timedelta(days=HORIZON_DAYS)
        if clock["now"] >= horizon and clock["closed_until"] >= horizon:
            matured += 1
            labels, probs = groups.setdefault(name, {}).setdefault(version, ([], []))
            labels.append(1 if label else 0)
            probs.append(float(probability))
        else:
            immature += 1
    quality: dict = {}
    for name, versions in groups.items():
        for version, (labels, probs) in versions.items():
            two_classes = 0 < sum(labels) < len(labels)
            # Как оракул курса (data/expected.json, сценарий drift): log loss определён
            # на любом непустом наборе, ROC-AUC — только на двухклассовом; статус ok —
            # только для двухклассового набора.
            quality.setdefault(name, {})[version] = {
                "n": len(labels),
                "log_loss": log_loss(labels, probs),
                "roc_auc": roc_auc(labels, probs) if two_classes else None,
                "status": "ok" if two_classes else "not_assessed",
            }
    return {"matured": matured, "immature": immature}, {"by_version": quality}


# ---------------------------------------------------------------- отчёт

def build_report(cur, store) -> dict:
    clock = read_clock(cur)
    counters = read_counters(cur)
    drift = drift_block(cur, clock)
    labels, quality = labels_and_quality(cur, clock)
    input_quality = {
        name: counters[name]
        for name in (
            "received_total",
            "invalid_events",
            "conflicts",
            "closed_past_rejected",
            "duplicates",
            "unattributed",
            "attributed_new",
            "requests_invalid",
            "requests_conflict",
            "non_purchase_rows",
            "cancellations",
        )
    }
    input_quality["since_last_advance"] = {
        "received": counters["window_received"],
        "invalid_events": counters["window_invalid"],
    }
    return {
        "now": clock["now"].isoformat(),
        "closed_until": clock["closed_until"].isoformat(),
        "input_quality": input_quality,
        "drift": drift,
        "predictions": predictions_block(cur),
        "stream_health": stream_health(store),
        "labels": labels,
        "quality": quality,
    }


def public_report(report: dict) -> dict:
    report = dict(report)
    drift = dict(report["drift"])
    drift.pop("_alert", None)
    report["drift"] = drift
    return report


# ---------------------------------------------------------------- алерты

SEVERITY = {
    "drift": "critical",
    "input_quality": "warning",
    "event_conflict": "warning",
    "stream_lag": "warning",
}


def _open_alert(cur, kind: str, reason: str, counter_value: int | None = None) -> bool:
    """Открывает алерт, если открытого того же kind нет; id стабилен: <kind>-<seq>."""
    cur.execute("SELECT 1 FROM hw5.alerts WHERE kind = %s AND status = 'open' LIMIT 1", (kind,))
    if cur.fetchone() is not None:
        return False
    cur.execute("SELECT nextval(pg_get_serial_sequence('hw5.alerts', 'seq'))")
    seq = cur.fetchone()[0]
    cur.execute(
        "INSERT INTO hw5.alerts (seq, id, kind, severity, reason, status, counter_value) "
        "VALUES (%s, %s, %s, %s, %s, 'open', %s)",
        (seq, f"{kind}-{seq}", kind, SEVERITY[kind], reason, counter_value),
    )
    return True


def close_input_window(cur) -> None:
    """Закрытие окна при успешном продвижении времени: оценить input_quality, затем обнулить окно."""
    cur.execute("SELECT pg_advisory_xact_lock(%s)", (ALERT_LOCK,))
    cur.execute("SELECT window_received, window_invalid FROM hw5.counters WHERE id = 1 FOR UPDATE")
    received, invalid = (int(x) for x in cur.fetchone())
    if received >= 20 and invalid * 20 >= received:
        _open_alert(cur, "input_quality", f"invalid_events={invalid}/{received}>=5%")
    cur.execute("UPDATE hw5.counters SET window_received = 0, window_invalid = 0 WHERE id = 1")


def evaluate_alerts(cur, store, report: dict | None = None) -> dict:
    """drift, stream_lag, event_conflict — при продвижении времени и при каждом чтении отчёта."""
    cur.execute("SELECT pg_advisory_xact_lock(%s)", (ALERT_LOCK,))
    if report is None:
        report = build_report(cur, store)
    drift = report["drift"]
    if drift["_alert"]:
        _open_alert(cur, "drift", f"half_l1={drift['statistic']:.6f}>=0.20")
    idle = report["stream_health"]["oldest_pending_idle_seconds"]
    if idle >= STREAM_LAG_SECONDS:
        _open_alert(cur, "stream_lag", f"oldest_pending_idle_seconds={idle}>=120")
    counters = report["input_quality"]
    conflicts = counters["conflicts"] + counters["requests_conflict"]
    cur.execute(
        "INSERT INTO hw5.alert_state (kind, last_counter) VALUES ('event_conflict', 0) "
        "ON CONFLICT (kind) DO NOTHING"
    )
    cur.execute("SELECT last_counter FROM hw5.alert_state WHERE kind = 'event_conflict' FOR UPDATE")
    last = int(cur.fetchone()[0])
    if conflicts > last:
        if _open_alert(cur, "event_conflict", f"conflicts={conflicts}>{last}", conflicts):
            cur.execute(
                "UPDATE hw5.alert_state SET last_counter = %s WHERE kind = 'event_conflict'", (conflicts,)
            )
    return report


def _alert_json(row) -> dict:
    alert_id, kind, severity, reason, status, opened_at, acked_at = row
    return {
        "id": alert_id,
        "kind": kind,
        "severity": severity,
        "reason": reason,
        "opened_at": iso_utc(opened_at),
        "status": status,
        "acked_at": iso_utc(acked_at),
    }


ALERT_COLUMNS = "id, kind, severity, reason, status, opened_at, acked_at"


def list_alerts(cur) -> list[dict]:
    cur.execute(f"SELECT {ALERT_COLUMNS} FROM hw5.alerts ORDER BY seq DESC")
    return [_alert_json(row) for row in cur.fetchall()]


def ack_alert(cur, alert_id: str) -> dict | None:
    cur.execute(
        "UPDATE hw5.alerts SET status = 'acknowledged', acked_at = now() "
        "WHERE id = %s AND status = 'open'",
        (alert_id,),
    )
    cur.execute(f"SELECT {ALERT_COLUMNS} FROM hw5.alerts WHERE id = %s", (alert_id,))
    row = cur.fetchone()
    return None if row is None else _alert_json(row)
