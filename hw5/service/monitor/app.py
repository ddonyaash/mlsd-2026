"""monitor, 8084: мониторинг данных и алерты (TECHNICAL.md §11).

GET /health, GET /monitor/report, GET /monitor/alerts, POST /monitor/alerts/{id}/ack.
Отчёт и чтение алертов оценивают drift, stream_lag, event_conflict;
input_quality — только при продвижении времени (это делает stream-worker).
"""
from __future__ import annotations

import sys

sys.path.insert(0, "/opt/hw5/src")

from hw5 import monitoring  # noqa: E402
from hw5.common import pg_connect, redis_client  # noqa: E402
from hw5.httpd import ApiError, serve  # noqa: E402
from hw5.schema import ensure_schema  # noqa: E402

STORE = redis_client()


def _with_cursor(action):
    conn = pg_connect()
    try:
        with conn, conn.cursor() as cur:
            return action(cur)
    finally:
        conn.close()


def health(_query, _body):
    _with_cursor(lambda cur: cur.execute("SELECT 1"))
    return 200, {"status": "ok"}


def report(_query, _body):
    return 200, monitoring.public_report(_with_cursor(lambda cur: monitoring.evaluate_alerts(cur, STORE)))


def alerts(_query, _body):
    def action(cur):
        monitoring.evaluate_alerts(cur, STORE)
        return monitoring.list_alerts(cur)

    return 200, {"alerts": _with_cursor(action)}


def ack(query, _body):
    tail = query.get("_tail", "")
    if not tail.endswith("/ack") or len(tail) <= len("/ack"):
        raise ApiError(404, "not_found", "нет такого маршрута")
    alert_id = tail[: -len("/ack")]
    alert = _with_cursor(lambda cur: monitoring.ack_alert(cur, alert_id))
    if alert is None:
        raise ApiError(404, "alert_not_found", f"нет алерта {alert_id}")
    return 200, alert


if __name__ == "__main__":
    ensure_schema()
    serve(
        {
            ("GET", "/health"): health,
            ("GET", "/monitor/report"): report,
            ("GET", "/monitor/alerts"): alerts,
            ("POST", "/monitor/alerts/*"): ack,
        },
        8084,
    )
