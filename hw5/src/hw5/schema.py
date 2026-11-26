"""Схема Postgres HW5: активная версия HW4 и постоянное состояние потока.

Всё состояние потока (время, события, журнал терминальных исходов, счётчики,
задания, прогнозы, отказы, алерты) — в Postgres: применение события,
фиксация event_id, счётчики и журнал меняются одной транзакцией (§6).
"""
from __future__ import annotations

import time

from hw5.common import load_request, pg_connect, request_date

DDL = [
    "CREATE SCHEMA IF NOT EXISTS hw4",
    """
    CREATE TABLE IF NOT EXISTS hw4.active_model (
        id BIGSERIAL PRIMARY KEY,
        model_name TEXT NOT NULL,
        model_version TEXT NOT NULL,
        activation_id TEXT NOT NULL UNIQUE,
        state_id TEXT NOT NULL,
        activated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    "CREATE SCHEMA IF NOT EXISTS hw5",
    """
    CREATE TABLE IF NOT EXISTS hw5.clock (
        id INT PRIMARY KEY CHECK (id = 1),
        now DATE NOT NULL,
        closed_until DATE NOT NULL,
        observed_until DATE NOT NULL,
        reference_until DATE NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw5.counters (
        id INT PRIMARY KEY CHECK (id = 1),
        received_total BIGINT NOT NULL DEFAULT 0,
        invalid_events BIGINT NOT NULL DEFAULT 0,
        conflicts BIGINT NOT NULL DEFAULT 0,
        closed_past_rejected BIGINT NOT NULL DEFAULT 0,
        duplicates BIGINT NOT NULL DEFAULT 0,
        unattributed BIGINT NOT NULL DEFAULT 0,
        attributed_new BIGINT NOT NULL DEFAULT 0,
        non_purchase_rows BIGINT NOT NULL DEFAULT 0,
        cancellations BIGINT NOT NULL DEFAULT 0,
        requests_invalid BIGINT NOT NULL DEFAULT 0,
        requests_conflict BIGINT NOT NULL DEFAULT 0,
        predictions_written BIGINT NOT NULL DEFAULT 0,
        window_received BIGINT NOT NULL DEFAULT 0,
        window_invalid BIGINT NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw5.journal (
        stream TEXT NOT NULL,
        entry_ms BIGINT NOT NULL,
        entry_seq BIGINT NOT NULL,
        outcome TEXT NOT NULL,
        terminal BOOLEAN NOT NULL,
        ref TEXT,
        at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (stream, entry_ms, entry_seq)
    )
    """,
    "CREATE INDEX IF NOT EXISTS journal_open ON hw5.journal (stream, entry_ms, entry_seq) WHERE NOT terminal",
    """
    CREATE TABLE IF NOT EXISTS hw5.events (
        event_id TEXT PRIMARY KEY,
        entry_id TEXT NOT NULL,
        content JSON NOT NULL,
        customer_id TEXT NOT NULL,
        invoice_id TEXT NOT NULL,
        stock_code TEXT NOT NULL,
        quantity BIGINT NOT NULL,
        unit_price NUMERIC(30, 6) NOT NULL,
        day DATE NOT NULL,
        kind TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS events_client_day ON hw5.events (customer_id, day)",
    """
    CREATE TABLE IF NOT EXISTS hw5.rejections (
        seq BIGSERIAL PRIMARY KEY,
        entry_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        reason TEXT NOT NULL,
        ref TEXT,
        at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw5.requests (
        request_id TEXT PRIMARY KEY,
        entry_id TEXT NOT NULL,
        client_id TEXT NOT NULL,
        as_of DATE NOT NULL,
        content JSON NOT NULL,
        outcome TEXT NOT NULL,
        features JSON,
        model_name TEXT,
        model_version TEXT,
        educational_now DATE NOT NULL,
        state TEXT NOT NULL,
        accepted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        pair_fixed_at TIMESTAMPTZ
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw5.predictions (
        request_id TEXT PRIMARY KEY,
        body JSON NOT NULL,
        status TEXT NOT NULL,
        client_id TEXT NOT NULL,
        as_of DATE NOT NULL,
        model_name TEXT,
        model_version TEXT,
        probability DOUBLE PRECISION,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw5.alerts (
        seq BIGSERIAL PRIMARY KEY,
        id TEXT NOT NULL UNIQUE,
        kind TEXT NOT NULL,
        severity TEXT NOT NULL,
        reason TEXT NOT NULL,
        status TEXT NOT NULL,
        opened_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        acked_at TIMESTAMPTZ,
        counter_value BIGINT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS hw5.alert_state (
        kind TEXT PRIMARY KEY,
        last_counter BIGINT NOT NULL DEFAULT 0
    )
    """,
]

SCHEMA_LOCK = 52_005


def ensure_schema(attempts: int = 90, init_clock: bool = True) -> None:
    """Идемпотентно создаёт таблицы; начальное время — из request.json, только в чистой среде (§2)."""
    last = None
    for _ in range(attempts):
        try:
            conn = pg_connect()
        except Exception as error:  # noqa: BLE001 - Postgres поднимается независимо
            last = error
            time.sleep(2)
            continue
        try:
            with conn, conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_LOCK,))
                for statement in DDL:
                    cur.execute(statement)
                cur.execute("INSERT INTO hw5.counters (id) VALUES (1) ON CONFLICT (id) DO NOTHING")
                if init_clock:
                    request = load_request()
                    start = request_date(request["observed_from"])
                    cur.execute(
                        "INSERT INTO hw5.clock (id, now, closed_until, observed_until, reference_until) "
                        "VALUES (1, %s, %s, %s, %s) ON CONFLICT (id) DO NOTHING",
                        (
                            start,
                            start,
                            request_date(request["observed_until"]),
                            request_date(request["reference_until"]),
                        ),
                    )
            return
        except Exception as error:  # noqa: BLE001
            last = error
            time.sleep(2)
        finally:
            conn.close()
    raise RuntimeError(f"Postgres недоступен: {last!r}")
