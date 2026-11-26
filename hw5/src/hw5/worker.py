"""stream-worker HW5 (TECHNICAL.md §§4–10): Redis Streams -> Postgres.

Надёжность:
- каждая запись потока обрабатывается одной транзакцией Postgres: эффект,
  фиксация event_id/request_id, счётчики и журнал терминального исхода
  (ключ журнала — ID записи потока); XACK — только после COMMIT;
- повторная доставка той же записи опознаётся по журналу и лишь
  подтверждается; после рестарта worker забирает неподтверждённые записи
  (XAUTOCLAIM) и перечитывает свою историю pending с ID 0;
- задания `ok`, ждущие активной версии или модели, не блокируют поток:
  их исходная запись остаётся неподтверждённой, повторы — с коротким
  таймаутом, события и `no_history` обрабатываются дальше.
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
import urllib.error
import urllib.request
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

import psycopg2
import redis

from hw5 import monitoring
from hw5.common import EVENTS_STREAM, GROUP, REQUESTS_STREAM, iso_utc, pg_connect, redis_client, utc_now_iso
from hw5.features import CANCEL, OTHER, PURCHASE, classify, compute
from hw5.httpd import ApiError
from hw5.schema import ensure_schema

log = logging.getLogger("stream-worker")

CONSUMER = os.getenv("WORKER_CONSUMER", "stream-worker")
MODEL_SERVICE = os.getenv("MODEL_SERVICE_URL", "http://model-service:8082")
MODEL_TIMEOUT = float(os.getenv("MODEL_TIMEOUT", "3"))
RETRY_SECONDS = float(os.getenv("MODEL_RETRY_SECONDS", "1"))
BATCH = 50

EVENT_FIELDS = frozenset(
    {"event_id", "invoice_id", "stock_code", "description", "quantity", "invoice_at", "unit_price", "customer_id", "country"}
)
EVENT_STRINGS = ("event_id", "invoice_id", "stock_code", "description", "invoice_at", "unit_price", "customer_id", "country")
REQUEST_FIELDS = frozenset({"request_id", "client_id", "as_of"})
PRICE = re.compile(r"-?\d+\.\d{6}")
DAY = re.compile(r"\d{4}-\d{2}-\d{2}")
STAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")
JOURNAL_STREAM = {EVENTS_STREAM: "events", REQUESTS_STREAM: "requests"}
POINTS = ("after_receive", "after_state_write", "after_choice_write", "after_result_write_before_ack")


def entry_key(entry_id: str) -> tuple[int, int]:
    ms, _, seq = (entry_id or "0-0").partition("-")
    return int(ms), int(seq or 0)


def parse_day(value: str) -> date | None:
    if not isinstance(value, str) or not DAY.fullmatch(value):
        return None
    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


# ---------------------------------------------------------------- разбор записей

def parse_event(fields: dict | None) -> dict | None:
    """Точная схема события (§4) или None (invalid_event)."""
    raw = (fields or {}).get("payload")
    if not isinstance(raw, str):
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(data, dict) or set(data) != EVENT_FIELDS:
        return None
    if any(not isinstance(data[name], str) for name in EVENT_STRINGS):
        return None
    quantity = data["quantity"]
    if isinstance(quantity, bool) or not isinstance(quantity, int):
        return None
    if not data["event_id"] or not PRICE.fullmatch(data["unit_price"]) or not STAMP.fullmatch(data["invoice_at"]):
        return None
    try:
        moment = datetime.strptime(data["invoice_at"], "%Y-%m-%dT%H:%M:%S")
        price = Decimal(data["unit_price"])
    except (ValueError, InvalidOperation):
        return None
    event = dict(data)
    event["_day"] = moment.date()
    event["_price"] = price
    return event


def same_event(stored: dict, event: dict) -> bool:
    """Строки — посимвольно, quantity — как целое, unit_price — по числовому значению (§4)."""
    for name in EVENT_FIELDS:
        if name == "unit_price":
            try:
                if Decimal(str(stored.get(name))) != event["_price"]:
                    return False
            except (InvalidOperation, ValueError):
                return False
        elif stored.get(name) != event[name]:
            return False
    return True


def parse_request(fields: dict | None) -> dict | None:
    raw = (fields or {}).get("payload")
    if not isinstance(raw, str):
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(data, dict) or set(data) != REQUEST_FIELDS:
        return None
    if any(not isinstance(data[name], str) for name in REQUEST_FIELDS):
        return None
    if not data["request_id"] or not data["client_id"] or parse_day(data["as_of"]) is None:
        return None
    return data


# ---------------------------------------------------------------- пауза

class Pause:
    """Точка остановки живёт в памяти процесса и не переживает рестарт (§8)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.point: str | None = None
        self.kind: str | None = None
        self.paused_at: str | None = None
        self.detail: dict | None = None
        self._resume = threading.Event()

    def arm(self, point: str, kind: str | None) -> dict:
        with self._lock:
            self.point = point
            self.kind = kind if point == "after_receive" else None
            self.paused_at = None
            self.detail = None
            self._resume = threading.Event()
            return {"armed": True, "point": self.point, "kind": self.kind}

    def state(self) -> dict:
        with self._lock:
            return {
                "armed": self.point is not None,
                "point": self.point,
                "kind": self.kind,
                "paused_at": self.paused_at,
                "detail": self.detail,
            }

    def resume(self) -> dict:
        with self._lock:
            was_paused = self.paused_at is not None
            self.paused_at = None
            self._resume.set()
            return {"resumed": was_paused, "armed": self.point is not None}

    def armed_for(self, point: str) -> bool:
        with self._lock:
            return self.point == point

    def check(self, point: str, kind: str | None, detail: dict) -> None:
        """Однократное срабатывание: разрядить, остановить весь worker до resume."""
        with self._lock:
            if self.point != point:
                return
            if point == "after_receive" and self.kind != kind:
                return
            self.point = None
            self.kind = kind
            self.paused_at = utc_now_iso()
            self.detail = dict(detail, point=point)
            waiter = self._resume
        log.info("pause at %s: %s", point, detail)
        waiter.wait()


# ---------------------------------------------------------------- worker

class Worker:
    def __init__(self) -> None:
        self.store = redis_client(socket_timeout=10)
        self.conn = None
        self.pause = Pause()
        self.ready = threading.Event()
        self.waiting: dict[str, dict] = {}
        self.history: dict[str, str | None] = {EVENTS_STREAM: "0", REQUESTS_STREAM: "0"}
        self.model_backoff_until = 0.0

    # ---- инфраструктура

    def db(self):
        if self.conn is None or self.conn.closed:
            self.conn = pg_connect()
        return self.conn

    def reset_connections(self) -> None:
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:  # noqa: BLE001
            pass
        self.conn = None
        self.history = {EVENTS_STREAM: "0", REQUESTS_STREAM: "0"}

    def startup(self) -> None:
        ensure_schema()
        while True:
            try:
                for stream in (EVENTS_STREAM, REQUESTS_STREAM):
                    try:
                        self.store.xgroup_create(stream, GROUP, id="0", mkstream=True)
                    except redis.exceptions.ResponseError as error:
                        if "BUSYGROUP" not in str(error):
                            raise
                    self.claim_orphans(stream)
                break
            except redis.exceptions.RedisError as error:
                log.warning("redis not ready: %s", error)
                time.sleep(1)
        self.ready.set()
        log.info("stream-worker ready (consumer %s)", CONSUMER)

    def claim_orphans(self, stream: str) -> None:
        """Забрать неподтверждённые записи любого прежнего потребителя группы (§4)."""
        start = "0-0"
        while True:
            result = self.store.xautoclaim(stream, GROUP, CONSUMER, min_idle_time=0, start_id=start, count=100)
            start = result[0]
            if start in ("0-0", b"0-0"):
                return

    def run(self) -> None:
        while True:
            try:
                worked = self.step()
            except (psycopg2.Error, redis.exceptions.RedisError, OSError) as error:
                log.warning("iteration failed, retrying: %s", error)
                self.reset_connections()
                time.sleep(1)
                continue
            if not worked:
                time.sleep(0.05)

    def step(self) -> bool:
        worked = self.pump(EVENTS_STREAM)
        worked = self.pump(REQUESTS_STREAM) or worked
        worked = self.process_waiting() or worked
        return worked

    def pump(self, stream: str) -> bool:
        cursor = self.history[stream]
        response = self.store.xreadgroup(GROUP, CONSUMER, {stream: cursor or ">"}, count=BATCH)
        entries = response[0][1] if response else []
        if cursor is not None:
            if not entries:
                self.history[stream] = None
                return False
            self.history[stream] = entries[-1][0]
        handler = self.handle_event if stream == EVENTS_STREAM else self.handle_request
        for entry_id, fields in entries:
            handler(entry_id, fields)
        return bool(entries)

    def journal(self, cur, stream: str, entry_id: str):
        ms, seq = entry_key(entry_id)
        cur.execute(
            "SELECT terminal FROM hw5.journal WHERE stream = %s AND entry_ms = %s AND entry_seq = %s",
            (JOURNAL_STREAM[stream], ms, seq),
        )
        row = cur.fetchone()
        return None if row is None else bool(row[0])

    def record(self, cur, stream: str, entry_id: str, outcome: str, terminal: bool, ref: str | None) -> None:
        ms, seq = entry_key(entry_id)
        cur.execute(
            "INSERT INTO hw5.journal (stream, entry_ms, entry_seq, outcome, terminal, ref) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (JOURNAL_STREAM[stream], ms, seq, outcome, terminal, ref),
        )

    @staticmethod
    def bump(cur, **deltas: int) -> None:
        assignments = ", ".join(f"{name} = {name} + %s" for name in deltas)
        cur.execute(f"UPDATE hw5.counters SET {assignments} WHERE id = 1", tuple(deltas.values()))

    @staticmethod
    def reject(cur, entry_id: str, kind: str, reason: str, ref: str | None) -> None:
        cur.execute(
            "INSERT INTO hw5.rejections (entry_id, kind, reason, ref) VALUES (%s, %s, %s, %s)",
            (entry_id, kind, reason, ref),
        )

    # ---- события

    def handle_event(self, entry_id: str, fields: dict | None) -> None:
        event = parse_event(fields)
        detail = {"entry_id": entry_id, "event_id": event["event_id"] if event else None}
        self.pause.check("after_receive", "event", detail)
        conn = self.db()
        applied = False
        with conn, conn.cursor() as cur:
            if self.journal(cur, EVENTS_STREAM, entry_id) is None:
                self.apply_event(cur, entry_id, event)
                applied = True
        if applied:
            self.pause.check("after_state_write", "event", detail)
        self.store.xack(EVENTS_STREAM, GROUP, entry_id)

    def apply_event(self, cur, entry_id: str, event: dict | None) -> None:
        """Порядок проверок §4: схема -> идентичность -> закрытие -> приём."""
        deltas = {"received_total": 1, "window_received": 1}
        if event is None:
            deltas.update(invalid_events=1, window_invalid=1)
            self.reject(cur, entry_id, "event", "invalid_event", None)
            outcome, ref = "invalid_event", None
        else:
            ref = event["event_id"]
            cur.execute("SELECT content FROM hw5.events WHERE event_id = %s", (ref,))
            row = cur.fetchone()
            if row is not None:
                stored = row[0] if isinstance(row[0], dict) else json.loads(row[0])
                if same_event(stored, event):
                    deltas["duplicates"] = 1
                    outcome = "duplicate"
                else:
                    deltas["conflicts"] = 1
                    self.reject(cur, entry_id, "event", "conflict", ref)
                    outcome = "conflict"
            else:
                cur.execute("SELECT closed_until FROM hw5.clock WHERE id = 1")
                closed_until = cur.fetchone()[0]
                if event["_day"] < closed_until:
                    deltas["closed_past_rejected"] = 1
                    self.reject(cur, entry_id, "event", "closed_past", ref)
                    outcome = "closed_past"
                else:
                    kind = classify(event["invoice_id"], event["quantity"], event["_price"])
                    content = {name: event[name] for name in EVENT_FIELDS}
                    cur.execute(
                        "INSERT INTO hw5.events (event_id, entry_id, content, customer_id, invoice_id, stock_code, "
                        "quantity, unit_price, day, kind) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                        (
                            ref,
                            entry_id,
                            json.dumps(content, ensure_ascii=False, sort_keys=True),
                            event["customer_id"],
                            event["invoice_id"],
                            event["stock_code"],
                            event["quantity"],
                            event["_price"],
                            event["_day"],
                            kind,
                        ),
                    )
                    if event["customer_id"] == "":
                        deltas["unattributed"] = 1
                        outcome = "unattributed"
                    else:
                        deltas["attributed_new"] = 1
                        if kind == OTHER:
                            deltas["non_purchase_rows"] = 1
                        elif kind == CANCEL:
                            deltas["cancellations"] = 1
                        outcome = "accepted"
        self.bump(cur, **deltas)
        self.record(cur, EVENTS_STREAM, entry_id, outcome, True, ref)

    # ---- задания

    def handle_request(self, entry_id: str, fields: dict | None) -> None:
        request = parse_request(fields)
        detail = {"entry_id": entry_id, "request_id": request["request_id"] if request else None}
        self.pause.check("after_receive", "request", detail)
        conn = self.db()
        ack = False
        result_written = False
        with conn, conn.cursor() as cur:
            state = self.journal(cur, REQUESTS_STREAM, entry_id)
            if state is True:
                ack = True
            elif state is False:
                # Редоставка исходной записи принятого задания: продолжить по сохранённому выбору.
                cur.execute("SELECT request_id FROM hw5.requests WHERE entry_id = %s", (entry_id,))
                row = cur.fetchone()
                if row is not None:
                    self.enqueue(entry_id, row[0])
            else:
                ack, result_written = self.accept_request(cur, entry_id, request)
        if result_written:
            self.pause.check("after_result_write_before_ack", "request", detail)
        if ack:
            self.store.xack(REQUESTS_STREAM, GROUP, entry_id)

    def enqueue(self, entry_id: str, request_id: str) -> None:
        if entry_id not in self.waiting:
            self.waiting[entry_id] = {"request_id": request_id, "next_try": 0.0, "choice_checked": False}

    def accept_request(self, cur, entry_id: str, request: dict | None) -> tuple[bool, bool]:
        """Порядок проверок §7: схема -> идентичность -> as_of == now -> фиксация выбора."""
        if request is None:
            self.bump(cur, requests_invalid=1)
            self.reject(cur, entry_id, "request", "invalid_request", None)
            self.record(cur, REQUESTS_STREAM, entry_id, "invalid_request", True, None)
            return True, False
        request_id = request["request_id"]
        cur.execute("SELECT content FROM hw5.requests WHERE request_id = %s FOR UPDATE", (request_id,))
        row = cur.fetchone()
        if row is not None:
            stored = row[0] if isinstance(row[0], dict) else json.loads(row[0])
            if stored == request:
                self.record(cur, REQUESTS_STREAM, entry_id, "repeat", True, request_id)
            else:
                self.bump(cur, requests_conflict=1)
                self.reject(cur, entry_id, "request", "conflict", request_id)
                self.record(cur, REQUESTS_STREAM, entry_id, "conflict", True, request_id)
            return True, False

        cur.execute("SELECT now FROM hw5.clock WHERE id = 1")
        now = cur.fetchone()[0]
        as_of = parse_day(request["as_of"])
        if as_of != now:
            self.bump(cur, requests_invalid=1)
            self.reject(cur, entry_id, "request", "invalid_request", request_id)
            self.record(cur, REQUESTS_STREAM, entry_id, "invalid_request", True, request_id)
            return True, False

        # Снимок полученных событий клиента: признаки фиксируются один раз (§7).
        cur.execute(
            "SELECT invoice_id, stock_code, quantity, unit_price, day, kind FROM hw5.events "
            "WHERE customer_id = %s AND day < %s",
            (request["client_id"], as_of),
        )
        rows = [(r[0], r[1], int(r[2]), Decimal(r[3]), r[4], r[5]) for r in cur.fetchall()]
        features = compute(rows, as_of)
        content = json.dumps(request, sort_keys=True)
        if features["order_count_90d"] == 0:
            cur.execute(
                "INSERT INTO hw5.requests (request_id, entry_id, client_id, as_of, content, outcome, features, "
                "educational_now, state) VALUES (%s, %s, %s, %s, %s, 'no_history', NULL, %s, 'completed')",
                (request_id, entry_id, request["client_id"], as_of, content, now),
            )
            self.write_prediction(cur, request_id, request["client_id"], as_of, now, None, None, None, None)
            self.record(cur, REQUESTS_STREAM, entry_id, "no_history", True, request_id)
            return True, True

        model_name, model_version = self.active_pair(cur)
        cur.execute(
            "INSERT INTO hw5.requests (request_id, entry_id, client_id, as_of, content, outcome, features, "
            "model_name, model_version, educational_now, state, pair_fixed_at) "
            "VALUES (%s, %s, %s, %s, %s, 'ok', %s, %s, %s, %s, 'accepted', "
            "CASE WHEN %s IS NULL THEN NULL ELSE now() END)",
            (
                request_id,
                entry_id,
                request["client_id"],
                as_of,
                content,
                json.dumps(features),
                model_name,
                model_version,
                now,
                model_name,
            ),
        )
        self.record(cur, REQUESTS_STREAM, entry_id, "accepted", False, request_id)
        self.enqueue(entry_id, request_id)
        return False, False

    @staticmethod
    def active_pair(cur) -> tuple[str | None, str | None]:
        """Атомарное чтение hw4.active_model: последняя активация."""
        cur.execute("SELECT model_name, model_version FROM hw4.active_model ORDER BY id DESC LIMIT 1")
        row = cur.fetchone()
        return (None, None) if row is None else (row[0], str(row[1]))

    def write_prediction(self, cur, request_id, client_id, as_of, now, features, name, version, probability) -> None:
        status = "no_history" if probability is None else "ok"
        body = {
            "request_id": request_id,
            "client_id": client_id,
            "as_of": as_of.isoformat(),
            "status": status,
            "features": features,
            "model_name": name,
            "model_version": version,
            "probability": probability,
            "educational_now": now.isoformat(),
            "created_at": utc_now_iso(),
        }
        cur.execute(
            "INSERT INTO hw5.predictions (request_id, body, status, client_id, as_of, model_name, model_version, "
            "probability) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT (request_id) DO NOTHING",
            (request_id, json.dumps(body), status, client_id, as_of, name, version, probability),
        )
        if cur.rowcount == 1:
            self.bump(cur, predictions_written=1)

    def process_waiting(self) -> bool:
        """Ожидающие ok-задания: фиксация пары при первой непустой активной версии, вызов модели."""
        if not self.waiting:
            return False
        worked = False
        for entry_id in sorted(self.waiting, key=entry_key):
            job = self.waiting.get(entry_id)
            if job is None or job["next_try"] > time.monotonic():
                continue
            conn = self.db()
            with conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT state, features, model_name, model_version, client_id, as_of, educational_now "
                    "FROM hw5.requests WHERE request_id = %s FOR UPDATE",
                    (job["request_id"],),
                )
                row = cur.fetchone()
                if row is None:
                    self.waiting.pop(entry_id, None)
                    continue
                state, features, name, version, client_id, as_of, educational_now = row
                features = features if isinstance(features, dict) else json.loads(features)
                done = state == "completed"
                if done:
                    cur.execute(
                        "UPDATE hw5.journal SET terminal = TRUE WHERE stream = 'requests' "
                        "AND entry_ms = %s AND entry_seq = %s",
                        entry_key(entry_id),
                    )
                elif name is None:
                    name, version = self.active_pair(cur)
                    if name is None:
                        job["next_try"] = time.monotonic() + 0.5
                        continue
                    cur.execute(
                        "UPDATE hw5.requests SET model_name = %s, model_version = %s, pair_fixed_at = now() "
                        "WHERE request_id = %s AND model_name IS NULL",
                        (name, version, job["request_id"]),
                    )
            if done:
                self.store.xack(REQUESTS_STREAM, GROUP, entry_id)
                self.waiting.pop(entry_id, None)
                continue
            detail = {"entry_id": entry_id, "request_id": job["request_id"]}
            if not job["choice_checked"]:
                job["choice_checked"] = True
                self.pause.check("after_choice_write", "request", detail)
            if time.monotonic() < self.model_backoff_until:
                continue
            probability = self.call_model(name, version, features)
            if probability is None:
                job["next_try"] = time.monotonic() + RETRY_SECONDS
                self.model_backoff_until = time.monotonic() + RETRY_SECONDS
                continue
            with conn, conn.cursor() as cur:
                self.write_prediction(cur, job["request_id"], client_id, as_of, educational_now,
                                      features, name, version, probability)
                cur.execute("UPDATE hw5.requests SET state = 'completed' WHERE request_id = %s", (job["request_id"],))
                cur.execute(
                    "UPDATE hw5.journal SET terminal = TRUE, outcome = 'ok' WHERE stream = 'requests' "
                    "AND entry_ms = %s AND entry_seq = %s",
                    entry_key(entry_id),
                )
            self.pause.check("after_result_write_before_ack", "request", detail)
            self.store.xack(REQUESTS_STREAM, GROUP, entry_id)
            self.waiting.pop(entry_id, None)
            worked = True
        return worked

    @staticmethod
    def call_model(name: str, version: str, features: dict) -> float | None:
        request = urllib.request.Request(
            f"{MODEL_SERVICE}/predict",
            data=json.dumps({"model_name": name, "model_version": version, "features": features}).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(request, timeout=MODEL_TIMEOUT) as response:
                body = json.loads(response.read().decode("utf-8"))
        except (OSError, ValueError, urllib.error.URLError) as error:
            log.info("model call failed (%s v%s): %s", name, version, error)
            return None
        probability = body.get("probability") if isinstance(body, dict) else None
        if isinstance(probability, bool) or not isinstance(probability, (int, float)):
            return None
        return float(probability)


# ---------------------------------------------------------------- HTTP 8083

def boundary(cur, stream: str) -> str:
    """Непрерывная граница: наибольший ID, до которого все записи терминальны (§5)."""
    cur.execute(
        "SELECT entry_ms, entry_seq FROM hw5.journal WHERE stream = %s AND NOT terminal "
        "ORDER BY entry_ms, entry_seq LIMIT 1",
        (stream,),
    )
    first_open = cur.fetchone()
    if first_open is None:
        cur.execute(
            "SELECT entry_ms, entry_seq FROM hw5.journal WHERE stream = %s "
            "ORDER BY entry_ms DESC, entry_seq DESC LIMIT 1",
            (stream,),
        )
    else:
        cur.execute(
            "SELECT entry_ms, entry_seq FROM hw5.journal WHERE stream = %s AND terminal "
            "AND (entry_ms, entry_seq) < (%s, %s) ORDER BY entry_ms DESC, entry_seq DESC LIMIT 1",
            (stream, first_open[0], first_open[1]),
        )
    row = cur.fetchone()
    return "0-0" if row is None else f"{row[0]}-{row[1]}"


def make_routes(worker: Worker) -> dict:
    def health(_query, _body):
        if not worker.ready.is_set():
            return 503, {"status": "starting"}
        return 200, {"status": "ok"}

    def status(_query, _body):
        conn = pg_connect()
        try:
            with conn, conn.cursor() as cur:
                clock = monitoring.read_clock(cur)
                counters = monitoring.read_counters(cur)
                last_event = boundary(cur, "events")
                last_request = boundary(cur, "requests")
        finally:
            conn.close()
        pending = monitoring.stream_health(worker.store)
        return 200, {
            "now": clock["now"].isoformat(),
            "closed_until": clock["closed_until"].isoformat(),
            "events_pending": pending["events_pending"],
            "requests_pending": pending["requests_pending"],
            **{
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
                    "predictions_written",
                )
            },
            "last_event_id": last_event,
            "last_request_id": last_request,
        }

    def rejections(query, _body):
        try:
            limit = max(1, min(int(query.get("limit", "50")), 1000))
        except ValueError as error:
            raise ApiError(400, "invalid_request", "limit — целое число") from error
        conn = pg_connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT entry_id, kind, reason, ref, at FROM hw5.rejections ORDER BY seq DESC LIMIT %s",
                    (limit,),
                )
                rows = cur.fetchall()
        finally:
            conn.close()
        return 200, {
            "rejections": [
                {"id": entry_id, "kind": kind, "reason": reason, "ref": ref, "at": iso_utc(at)}
                for entry_id, kind, reason, ref, at in rows
            ]
        }

    def set_time(_query, body):
        if not isinstance(body, dict):
            raise ApiError(400, "invalid_request", "нужны now и closed_until (YYYY-MM-DD)")
        new_now = parse_day(body.get("now"))
        new_closed = parse_day(body.get("closed_until"))
        if new_now is None or new_closed is None:
            raise ApiError(400, "invalid_request", "нужны now и closed_until (YYYY-MM-DD)")
        conn = pg_connect()
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT now, closed_until, observed_until FROM hw5.clock WHERE id = 1 FOR UPDATE"
                )
                now, closed, observed_until = cur.fetchone()
                if new_now < now or new_closed < closed:
                    raise ApiError(400, "invalid_request", "now и closed_until монотонно не убывают")
                if new_closed > new_now:
                    raise ApiError(400, "invalid_request", "closed_until <= now")
                if new_closed > observed_until:
                    raise ApiError(400, "invalid_request", "closed_until <= observed_until")
                changed = (new_now, new_closed) != (now, closed)
                if changed:
                    # §11: оценить закрывающееся окно -> обнулить его -> применить время.
                    monitoring.close_input_window(cur)
                    cur.execute(
                        "UPDATE hw5.clock SET now = %s, closed_until = %s WHERE id = 1", (new_now, new_closed)
                    )
            if changed:
                with conn, conn.cursor() as cur:
                    monitoring.evaluate_alerts(cur, worker.store)
        finally:
            conn.close()
        return 200, {"now": new_now.isoformat(), "closed_until": new_closed.isoformat()}

    def pause_get(_query, _body):
        return 200, worker.pause.state()

    def pause_post(_query, body):
        if not isinstance(body, dict) or body.get("point") not in POINTS:
            raise ApiError(400, "invalid_request", "point: " + ", ".join(POINTS))
        kind = body.get("kind")
        if body["point"] == "after_receive" and kind not in ("event", "request"):
            raise ApiError(400, "invalid_request", "для after_receive нужен kind: event|request")
        return 200, worker.pause.arm(body["point"], kind)

    def resume(_query, _body):
        return 200, worker.pause.resume()

    return {
        ("GET", "/health"): health,
        ("GET", "/stream/status"): status,
        ("GET", "/stream/rejections"): rejections,
        ("POST", "/admin/time"): set_time,
        ("GET", "/admin/pause"): pause_get,
        ("POST", "/admin/pause"): pause_post,
        ("POST", "/admin/resume"): resume,
    }
