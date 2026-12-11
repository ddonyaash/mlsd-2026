"""Durable state in SQLite (WAL) on a named volume shared by the services."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from contextlib import contextmanager
from datetime import date, timedelta
from typing import Any, Iterator

from . import common as c

SCHEMA = """
CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS daily (zone INTEGER, day TEXT, trip_count INTEGER, PRIMARY KEY (zone, day));
CREATE TABLE IF NOT EXISTS event_ids (event_id TEXT PRIMARY KEY, zone INTEGER, day TEXT, trip_count INTEGER);
CREATE TABLE IF NOT EXISTS weekly (slice INTEGER, week TEXT, demand INTEGER, PRIMARY KEY (slice, week));
CREATE TABLE IF NOT EXISTS journal (stream TEXT, rid TEXT, outcome TEXT, PRIMARY KEY (stream, rid));
CREATE TABLE IF NOT EXISTS rejections (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, rid TEXT, ms INTEGER, sq INTEGER, kind TEXT,
    rank INTEGER, reason TEXT, event_id TEXT, request_id TEXT, detail TEXT, at TEXT);
CREATE INDEX IF NOT EXISTS rejections_order ON rejections (ms DESC, sq DESC, rank DESC);
CREATE TABLE IF NOT EXISTS tasks (
    request_id TEXT PRIMARY KEY, slice TEXT, as_of TEXT, rid TEXT, batch_id TEXT,
    history TEXT, model_name TEXT, model_version TEXT, vector TEXT,
    educational_now TEXT, failure_counted INTEGER DEFAULT 0, created_at TEXT);
CREATE TABLE IF NOT EXISTS forecasts (
    request_id TEXT PRIMARY KEY, body TEXT, model_name TEXT, model_version TEXT,
    slice TEXT, as_of TEXT, value REAL, created_at TEXT);
CREATE TABLE IF NOT EXISTS batches (batch_id TEXT PRIMARY KEY, model_name TEXT, model_version TEXT);
CREATE TABLE IF NOT EXISTS idempotency (scope TEXT, key TEXT, payload TEXT, response TEXT, extra TEXT,
    PRIMARY KEY (scope, key));
CREATE TABLE IF NOT EXISTS alerts (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE, kind TEXT, severity TEXT, reason TEXT,
    opened_at TEXT, status TEXT, acked_at TEXT);
"""

COUNTERS = (
    "received_total",
    "invalid_events",
    "conflicts",
    "closed_past_rejected",
    "duplicates",
    "attributed_new",
    "requests_invalid",
    "requests_conflict",
    "forecasts_written",
)

_local = threading.local()
_init_lock = threading.Lock()
_initialised: set[str] = set()


def connect() -> sqlite3.Connection:
    conn = getattr(_local, "conn", None)
    if conn is not None:
        return conn
    path = c.STATE_DB
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    conn = sqlite3.connect(path, timeout=60, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=60000")
    with _init_lock:
        if path not in _initialised:
            conn.executescript(SCHEMA)
            _initialised.add(path)
    _local.conn = conn
    return conn


@contextmanager
def tx() -> Iterator[sqlite3.Connection]:
    """Serializable write transaction (BEGIN IMMEDIATE)."""
    conn = connect()
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")


@contextmanager
def read() -> Iterator[sqlite3.Connection]:
    conn = connect()
    conn.execute("BEGIN")
    try:
        yield conn
    finally:
        conn.execute("COMMIT")


# ----------------------------------------------------------------- kv -----
def kv_get(conn: sqlite3.Connection, key: str, default: Any = None) -> Any:
    row = conn.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
    return default if row is None else json.loads(row[0])


def kv_set(conn: sqlite3.Connection, key: str, value: Any) -> None:
    conn.execute(
        "INSERT INTO kv(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, json.dumps(value)),
    )


def get_time(conn: sqlite3.Connection) -> tuple[date, date]:
    value = kv_get(conn, "time")
    if value is None:
        start = c.calendar()["observed_from"]
        return start, start
    return date.fromisoformat(value["now"]), date.fromisoformat(value["closed_until"])


def set_time(conn: sqlite3.Connection, now: date, closed_until: date) -> None:
    kv_set(conn, "time", {"now": now.isoformat(), "closed_until": closed_until.isoformat()})


def get_counters(conn: sqlite3.Connection) -> dict[str, int]:
    stored = kv_get(conn, "counters", {}) or {}
    return {name: int(stored.get(name, 0)) for name in COUNTERS}


def add_counters(conn: sqlite3.Connection, delta: dict[str, int]) -> None:
    if not any(delta.values()):
        return
    current = get_counters(conn)
    for key, value in delta.items():
        current[key] = current.get(key, 0) + value
    kv_set(conn, "counters", current)


def get_since(conn: sqlite3.Connection) -> dict[str, int]:
    stored = kv_get(conn, "since", {}) or {}
    return {"received": int(stored.get("received", 0)), "invalid_events": int(stored.get("invalid_events", 0))}


def add_since(conn: sqlite3.Connection, received: int, invalid: int) -> None:
    if not received and not invalid:
        return
    since = get_since(conn)
    since["received"] += received
    since["invalid_events"] += invalid
    kv_set(conn, "since", since)


DEFAULT_MODEL = {
    "active": None,
    "activation_id": None,
    "state_id": None,
    "state_seq": 0,
    "previous": None,
    "last_evaluation": None,
    "last_rollback": None,
    "failure_streak": 0,
    "armed": False,
}


def get_model(conn: sqlite3.Connection) -> dict[str, Any]:
    stored = kv_get(conn, "model") or {}
    merged = dict(DEFAULT_MODEL)
    merged.update(stored)
    return merged


def set_model(conn: sqlite3.Connection, model: dict[str, Any]) -> None:
    kv_set(conn, "model", model)


def new_state_id(model: dict[str, Any]) -> str:
    model["state_seq"] = int(model.get("state_seq") or 0) + 1
    model["state_id"] = f"s-{model['state_seq']}"
    return model["state_id"]


# --------------------------------------------------------- rejections -----
def add_rejection(
    conn: sqlite3.Connection,
    rid: str,
    kind: str,
    reason: str,
    event_id: str | None,
    request_id: str | None,
    detail: str | None,
) -> None:
    ms, sq = c.rid_key(rid)
    conn.execute(
        "INSERT INTO rejections(rid, ms, sq, kind, rank, reason, event_id, request_id, detail, at) "
        "VALUES (?,?,?,?,?,?,?,?,?,?)",
        (rid, ms, sq, kind, 1 if kind == "event" else 0, reason, event_id, request_id, detail, c.utcnow()),
    )


def journal_has(conn: sqlite3.Connection, stream: str, rid: str) -> bool:
    return conn.execute("SELECT 1 FROM journal WHERE stream=? AND rid=?", (stream, rid)).fetchone() is not None


def journal_add(conn: sqlite3.Connection, stream: str, rid: str, outcome: str) -> None:
    conn.execute("INSERT OR IGNORE INTO journal(stream, rid, outcome) VALUES (?,?,?)", (stream, rid, outcome))


# ------------------------------------------------------------- demand -----
def demand(conn: sqlite3.Connection, slice_idx: int, week: date) -> int:
    row = conn.execute("SELECT demand FROM weekly WHERE slice=? AND week=?", (slice_idx, week.isoformat())).fetchone()
    return int(row[0]) if row else 0


def history(conn: sqlite3.Connection, slice_idx: int, as_of: date, observed_from: date) -> list[float]:
    """D(as_of - 7k) for k = 1..MAX_LAG; weeks before observed_from give 0."""
    weeks = [as_of - c.WEEK * k for k in range(1, c.MAX_LAG + 1)]
    lo = weeks[-1].isoformat()
    rows = conn.execute(
        "SELECT week, demand FROM weekly WHERE slice=? AND week>=? AND week<?",
        (slice_idx, lo, as_of.isoformat()),
    ).fetchall()
    found = {r[0]: r[1] for r in rows}
    return [float(found.get(w.isoformat(), 0)) if w >= observed_from else 0.0 for w in weeks]


def weekly_map(conn: sqlite3.Connection, weeks: list[date]) -> dict[tuple[int, str], int]:
    if not weeks:
        return {}
    marks = ",".join("?" * len(weeks))
    rows = conn.execute(
        f"SELECT slice, week, demand FROM weekly WHERE week IN ({marks})", [w.isoformat() for w in weeks]
    ).fetchall()
    return {(r[0], r[1]): r[2] for r in rows}


def matured(week: date, now: date, closed_until: date) -> bool:
    return now >= week + c.WEEK and closed_until >= week + c.WEEK


def window_start(now: date) -> date:
    return now - timedelta(days=90)
