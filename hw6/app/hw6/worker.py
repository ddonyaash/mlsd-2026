"""stream-worker: consumes hw6:events and hw6:requests (group hw6-workers).

Every record gets a terminal outcome written to the journal in the same SQLite
transaction as its effect; XACK happens only after COMMIT. Forecast tasks fix
their choice (feature history + version) durably and wait for the model
component; the original record stays pending until the result is saved.
"""

from __future__ import annotations

import json
import logging
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Any

import redis

from . import common as c
from . import domain as d
from . import state as s
from .httpd import ApiError, Router, serve

log = logging.getLogger("hw6.worker")
CONTROL_PORT = int(c.env("HW6_WORKER_CONTROL_PORT", "8091"))
POINTS = {
    "after_receive": None,
    "after_state_write": "event",
    "after_choice_write": "forecast",
    "after_result_write_before_ack": "forecast",
}
EVENT_FIELDS = {"event_id", "zone_id", "date", "trip_count"}
REQUEST_FIELDS = {"request_id", "slice", "as_of"}


# -------------------------------------------------------------- pause -----
class Pause:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.armed: dict[str, Any] | None = None
        self.kind: str | None = None
        self.paused_at: str | None = None
        self.detail: dict[str, Any] | None = None
        self.release = threading.Event()

    def arm(self, point: str, kind: str | None) -> dict[str, Any]:
        with self.lock:
            self.armed = {"point": point, "kind": kind}
            self.kind = kind
            self.paused_at = None
            self.detail = None
            self.release.clear()
            return {"armed": True, "kind": kind}

    def wants(self, point: str, kind: str) -> bool:
        armed = self.armed
        return bool(armed and armed["point"] == point and armed["kind"] == kind)

    def hit(self, point: str, kind: str, detail: dict[str, Any]) -> None:
        with self.lock:
            if not self.wants(point, kind):
                return
            self.armed = None
            self.kind = kind
            self.paused_at = c.utcnow()
            self.detail = detail
            release = self.release
        log.info("paused at %s: %s", point, detail)
        release.wait()

    def resume(self) -> dict[str, Any]:
        with self.lock:
            self.armed = None
            self.release.set()
            return {"resumed": True}

    def status(self) -> dict[str, Any]:
        with self.lock:
            return {"armed": self.armed is not None, "kind": self.kind,
                    "paused_at": self.paused_at, "detail": self.detail}


PAUSE = Pause()


# ------------------------------------------------------------- events -----
def event_problem(raw: Any, zone_to_slice: dict[int, int]) -> str | None:
    if not isinstance(raw, dict):
        return "payload_not_object"
    if set(raw) != EVENT_FIELDS:
        return "payload_fields"
    if not isinstance(raw["event_id"], str) or not raw["event_id"]:
        return "event_id_type"
    if not c.is_int(raw["zone_id"]):
        return "zone_id_type"
    if raw["zone_id"] not in zone_to_slice:
        return "zone_unknown"
    if c.parse_day(raw["date"]) is None:
        return "date_invalid"
    if not c.is_int(raw["trip_count"]):
        return "trip_count_type"
    if raw["trip_count"] < 0:
        return "trip_count_negative"
    return None


def parse_payload(fields: dict[str, Any] | None) -> Any:
    raw = (fields or {}).get("payload")
    if not isinstance(raw, str):
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return None


def apply_event(conn, rid: str, raw: Any, closed_until: date, delta: dict[str, int], since: list[int]) -> str:
    _, _, zone_to_slice = c.slices()
    delta["received_total"] += 1
    since[0] += 1
    event_id = raw.get("event_id") if isinstance(raw, dict) and isinstance(raw.get("event_id"), str) else None
    if event_problem(raw, zone_to_slice):
        delta["invalid_events"] += 1
        since[1] += 1
        s.add_rejection(conn, rid, "event", "invalid_event", event_id, None, None)
        return "invalid_event"
    zone, day, count = raw["zone_id"], raw["date"], raw["trip_count"]
    known = conn.execute("SELECT zone, day, trip_count FROM event_ids WHERE event_id=?", (event_id,)).fetchone()
    if known is not None:
        if (known[0], known[1], known[2]) == (zone, day, count):
            delta["duplicates"] += 1
            return "duplicate"
        delta["conflicts"] += 1
        s.add_rejection(conn, rid, "event", "conflict", event_id, None, "event_id")
        return "conflict"
    if date.fromisoformat(day) < closed_until:
        delta["closed_past_rejected"] += 1
        s.add_rejection(conn, rid, "event", "closed_past", event_id, None, None)
        return "closed_past"
    recorded = conn.execute("SELECT trip_count FROM daily WHERE zone=? AND day=?", (zone, day)).fetchone()
    if recorded is not None and recorded[0] != count:
        delta["conflicts"] += 1
        s.add_rejection(conn, rid, "event", "conflict", event_id, None, "daily_pair")
        return "conflict"
    conn.execute("INSERT INTO event_ids(event_id, zone, day, trip_count) VALUES (?,?,?,?)",
                 (event_id, zone, day, count))
    if recorded is None:
        conn.execute("INSERT INTO daily(zone, day, trip_count) VALUES (?,?,?)", (zone, day, count))
        week = c.week_start(date.fromisoformat(day)).isoformat()
        conn.execute(
            "INSERT INTO weekly(slice, week, demand) VALUES (?,?,?) "
            "ON CONFLICT(slice, week) DO UPDATE SET demand = demand + excluded.demand",
            (zone_to_slice[zone], week, count),
        )
    delta["attributed_new"] += 1
    return "accepted"


ATTEMPTS = 3


def process_events(client: redis.Redis, entries: list[tuple[str, dict[str, Any]]]) -> None:
    if not entries:
        return
    single = PAUSE.armed is not None and PAUSE.armed["point"] in ("after_receive", "after_state_write") \
        and PAUSE.armed["kind"] == "event"
    if single:
        for entry in entries:
            event_chunk(client, [entry], single=True)
        return
    try:
        event_chunk(client, entries, single=False)
    except Exception as error:  # noqa: BLE001
        # one bad record must not strand the whole read: fall back to record-by-record
        log.warning("event chunk of %d failed (%s); retrying one by one", len(entries), error)
        for entry in entries:
            event_one_robust(client, entry)


def event_one_robust(client: redis.Redis, entry: tuple[str, dict[str, Any]]) -> None:
    for attempt in range(ATTEMPTS):
        try:
            event_chunk(client, [entry], single=False)
            return
        except Exception as error:  # noqa: BLE001
            log.warning("event %s attempt %d failed: %s", entry[0], attempt + 1, error)
            time.sleep(0.2 * (attempt + 1))
    rid, fields = entry
    raw = parse_payload(fields)
    event_id = raw.get("event_id") if isinstance(raw, dict) and isinstance(raw.get("event_id"), str) else None
    with s.tx() as conn:  # cannot be applied (e.g. value out of storage range): terminal invalid_event
        if not s.journal_has(conn, c.EVENTS_STREAM, rid):
            s.add_rejection(conn, rid, "event", "invalid_event", event_id, None, None)
            s.journal_add(conn, c.EVENTS_STREAM, rid, "invalid_event")
            s.add_counters(conn, {"received_total": 1, "invalid_events": 1})
            s.add_since(conn, 1, 1)
    client.xack(c.EVENTS_STREAM, c.GROUP, rid)


def event_chunk(client: redis.Redis, chunk: list[tuple[str, dict[str, Any]]], single: bool) -> None:
    if single:
        rid, fields = chunk[0]
        raw = parse_payload(fields)
        event_id = raw.get("event_id") if isinstance(raw, dict) and isinstance(raw.get("event_id"), str) else None
        PAUSE.hit("after_receive", "event", {"id": rid, "event_id": event_id, "request_id": None})
    applied = []
    with s.tx() as conn:
        _, closed_until = s.get_time(conn)
        delta = {k: 0 for k in s.COUNTERS}
        since = [0, 0]
        for rid, fields in chunk:
            if s.journal_has(conn, c.EVENTS_STREAM, rid):
                continue
            outcome = apply_event(conn, rid, parse_payload(fields), closed_until, delta, since)
            s.journal_add(conn, c.EVENTS_STREAM, rid, outcome)
            applied.append(rid)
        s.add_counters(conn, delta)
        s.add_since(conn, since[0], since[1])
    if single and applied:
        rid, fields = chunk[0]
        raw = parse_payload(fields)
        event_id = raw.get("event_id") if isinstance(raw, dict) and isinstance(raw.get("event_id"), str) else None
        PAUSE.hit("after_state_write", "event", {"id": rid, "event_id": event_id, "request_id": None})
    client.xack(c.EVENTS_STREAM, c.GROUP, *[rid for rid, _ in chunk])


# ------------------------------------------------------------ requests ----
def version_of(model: dict[str, Any]) -> tuple[str, str] | None:
    active = model.get("active")
    return (active["model_name"], active["model_version"]) if active else None


def choose_version(conn, batch_id: str | None, model: dict[str, Any]) -> tuple[str, str] | None:
    active = version_of(model)
    if not batch_id:
        return active
    row = conn.execute("SELECT model_name, model_version FROM batches WHERE batch_id=?", (batch_id,)).fetchone()
    if row is not None:
        return row[0], row[1]
    if active is None:
        return None
    conn.execute("INSERT INTO batches(batch_id, model_name, model_version) VALUES (?,?,?)",
                 (batch_id, active[0], active[1]))
    return active


def build_vector(version: tuple[str, str], history: list[float], as_of: date) -> list[float] | None:
    order = c.load_schema(c.MODELS_DIR / version[0] / version[1])
    if order is None or not c.schema_compatible(order):
        return None
    return c.vector_for(order, history, as_of)


def handle_request(client: redis.Redis, rid: str, fields: dict[str, Any]) -> None:
    raw = parse_payload(fields)
    batch_id = (fields or {}).get("batch_key") or (fields or {}).get("batch_id")
    request_id = raw.get("request_id") if isinstance(raw, dict) and isinstance(raw.get("request_id"), str) else None
    PAUSE.hit("after_receive", "forecast", {"id": rid, "event_id": None, "request_id": request_id})
    names, _, _ = c.slices()
    action = "ack"
    fixed: dict[str, Any] | None = None
    with s.tx() as conn:
        if s.journal_has(conn, c.REQUESTS_STREAM, rid):
            action = "ack"
        else:
            valid = isinstance(raw, dict) and set(raw) == REQUEST_FIELDS and all(
                isinstance(raw[k], str) for k in REQUEST_FIELDS)
            as_of = c.parse_day(raw.get("as_of")) if valid else None
            if not valid or as_of is None or as_of.weekday() != 0 or raw["slice"] not in names:
                s.add_counters(conn, {"requests_invalid": 1})
                s.add_rejection(conn, rid, "request", "invalid_request", None, request_id, None)
                s.journal_add(conn, c.REQUESTS_STREAM, rid, "invalid_request")
            else:
                task = conn.execute("SELECT * FROM tasks WHERE request_id=?", (request_id,)).fetchone()
                if task is not None:
                    if task["slice"] != raw["slice"] or task["as_of"] != as_of.isoformat():
                        s.add_counters(conn, {"requests_conflict": 1})
                        s.add_rejection(conn, rid, "request", "conflict", None, request_id, "request_id")
                        s.journal_add(conn, c.REQUESTS_STREAM, rid, "conflict")
                    elif task["rid"] == rid:
                        action = "resume"
                    else:
                        s.journal_add(conn, c.REQUESTS_STREAM, rid, "replay")
                else:
                    now, _ = s.get_time(conn)
                    if as_of != now:
                        s.add_counters(conn, {"requests_invalid": 1})
                        s.add_rejection(conn, rid, "request", "invalid_request", None, request_id, None)
                        s.journal_add(conn, c.REQUESTS_STREAM, rid, "invalid_request")
                    else:
                        cal = c.calendar()
                        slice_idx = names.index(raw["slice"])
                        hist = s.history(conn, slice_idx, as_of, cal["observed_from"])
                        model = s.get_model(conn)
                        version = choose_version(conn, batch_id, model)
                        vector = build_vector(version, hist, as_of) if version else None
                        conn.execute(
                            "INSERT INTO tasks(request_id, slice, as_of, rid, batch_id, history, model_name, "
                            "model_version, vector, educational_now, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                            (request_id, raw["slice"], as_of.isoformat(), rid, batch_id, json.dumps(hist),
                             version[0] if version else None, version[1] if version else None,
                             json.dumps(vector) if vector is not None else None, now.isoformat(), c.utcnow()),
                        )
                        action = "new"
                        fixed = {"id": rid, "event_id": None, "request_id": request_id,
                                 "model_name": version[0] if version else None,
                                 "model_version": version[1] if version else None, "slice": raw["slice"]}
    if action == "ack":
        client.xack(c.REQUESTS_STREAM, c.GROUP, rid)
        return
    if action == "new":
        # keep the retry loop away from this task while it may sit in a pause point
        with _inflight_lock:
            _inflight.add(request_id)
        try:
            if fixed is not None:
                PAUSE.hit("after_choice_write", "forecast", fixed)
        except BaseException:
            with _inflight_lock:
                _inflight.discard(request_id)
            raise
        submit(request_id, claimed=True)
        return
    submit(request_id)


_inflight: set[str] = set()
_inflight_lock = threading.Lock()
# Model calls never run on the stream reader: a slow or blocked component must not
# delay other records (§14 "другие записи обрабатываются").
EXECUTOR = ThreadPoolExecutor(max_workers=int(c.env("HW6_CALL_WORKERS", "16")), thread_name_prefix="call")
FAILED_AT: dict[tuple[str, str], float] = {}
_client_holder: dict[str, redis.Redis] = {}


def completion_client() -> redis.Redis:
    if "c" not in _client_holder:
        _client_holder["c"] = redis.Redis(host=c.REDIS_HOST, port=c.REDIS_PORT, decode_responses=True,
                                          socket_timeout=30, socket_connect_timeout=5)
    return _client_holder["c"]


PER_VERSION = int(c.env("HW6_CALLS_PER_VERSION", "2"))
_running: dict[tuple[str, str] | None, int] = {}


def task_version(request_id: str) -> tuple[str, str] | None:
    row = s.connect().execute("SELECT model_name, model_version FROM tasks WHERE request_id=?",
                              (request_id,)).fetchone()
    return (row[0], row[1]) if row is not None and row[0] is not None else None


def submit(request_id: str, claimed: bool = False) -> bool:
    """Queue a completion attempt. A version that failed recently gets at most
    PER_VERSION concurrent calls, so a blocked component cannot occupy the pool
    (the retry loop re-offers the rest); healthy versions are not limited."""
    version = task_version(request_id)
    with _inflight_lock:
        if not claimed and request_id in _inflight:
            return False
        failing = version is not None and time.monotonic() - FAILED_AT.get(version, -1e9) < 10
        if failing and _running.get(version, 0) >= PER_VERSION:
            if claimed:
                _inflight.discard(request_id)
            return False
        _inflight.add(request_id)
        _running[version] = _running.get(version, 0) + 1

    def run() -> None:
        try:
            _try_complete(completion_client(), request_id)
        except Exception as error:  # noqa: BLE001
            log.exception("completion of %s failed: %s", request_id, error)
        finally:
            with _inflight_lock:
                _inflight.discard(request_id)
                _running[version] = max(0, _running.get(version, 1) - 1)

    EXECUTOR.submit(run)
    return True


def assign_version(request_id: str) -> None:
    with s.tx() as conn:
        task = conn.execute("SELECT * FROM tasks WHERE request_id=?", (request_id,)).fetchone()
        if task is None or task["model_name"] is not None:
            return
        version = choose_version(conn, task["batch_id"], s.get_model(conn))
        if version is None:
            return
        vector = build_vector(version, json.loads(task["history"]), date.fromisoformat(task["as_of"]))
        conn.execute("UPDATE tasks SET model_name=?, model_version=?, vector=? WHERE request_id=?",
                     (version[0], version[1], json.dumps(vector) if vector is not None else None, request_id))


def _try_complete(client: redis.Redis, request_id: str) -> bool:
    conn = s.connect()
    task = conn.execute("SELECT * FROM tasks WHERE request_id=?", (request_id,)).fetchone()
    if task is None:
        return False
    done = conn.execute("SELECT 1 FROM forecasts WHERE request_id=?", (request_id,)).fetchone()
    if done is not None:
        with s.tx() as wconn:
            s.journal_add(wconn, c.REQUESTS_STREAM, task["rid"], "completed")
        client.xack(c.REQUESTS_STREAM, c.GROUP, task["rid"])
        return True
    if task["model_name"] is None:
        assign_version(request_id)
        task = conn.execute("SELECT * FROM tasks WHERE request_id=?", (request_id,)).fetchone()
        if task["model_name"] is None:
            return False
    version = (task["model_name"], task["model_version"])
    vector = json.loads(task["vector"]) if task["vector"] else None
    value = None
    if vector is not None:
        try:
            value = d.call_predict(version[0], version[1], vector, request_id=request_id)
        except (d.ModelUnavailable, d.Incompatible) as error:
            log.info("model call failed for %s (%s/%s): %s", request_id, *version, error)
            value = None
            FAILED_AT[version] = time.monotonic()
        if value is not None and (not math.isfinite(value) or value < 0):
            value = None
    ok = value is not None
    if ok:
        FAILED_AT.pop(version, None)
    with s.tx() as wconn:
        model = s.get_model(wconn)
        active = version_of(model)
        exists = wconn.execute("SELECT 1 FROM forecasts WHERE request_id=?", (request_id,)).fetchone()
        if ok:
            if active == version:
                model["failure_streak"] = 0
            if exists is None:
                body = {
                    "request_id": request_id,
                    "slice": task["slice"],
                    "target_week_start": task["as_of"],
                    "target_week_end": (date.fromisoformat(task["as_of"]) + c.WEEK).isoformat(),
                    "status": "ok",
                    "value": value,
                    "model_name": version[0],
                    "model_version": version[1],
                    "educational_now": task["educational_now"],
                    "created_at": c.utcnow(),
                }
                wconn.execute(
                    "INSERT INTO forecasts(request_id, body, model_name, model_version, slice, as_of, value, "
                    "created_at) VALUES (?,?,?,?,?,?,?,?)",
                    (request_id, json.dumps(body), version[0], version[1], task["slice"], task["as_of"],
                     value, body["created_at"]),
                )
                s.add_counters(wconn, {"forecasts_written": 1})
            s.journal_add(wconn, c.REQUESTS_STREAM, task["rid"], "completed")
            s.set_model(wconn, model)
        else:
            counted = wconn.execute("SELECT failure_counted FROM tasks WHERE request_id=?",
                                    (request_id,)).fetchone()[0]
            if not counted:
                wconn.execute("UPDATE tasks SET failure_counted=1 WHERE request_id=?", (request_id,))
                if active == version:
                    model["failure_streak"] = int(model.get("failure_streak") or 0) + 1
                    maybe_auto_rollback(model)
                s.set_model(wconn, model)
    if ok:
        PAUSE.hit("after_result_write_before_ack", "forecast",
                  {"id": task["rid"], "event_id": None, "request_id": request_id})
        client.xack(c.REQUESTS_STREAM, c.GROUP, task["rid"])
    return ok


def maybe_auto_rollback(model: dict[str, Any]) -> None:
    limit = int(c.policy().get("rollback_failures", 3))
    if model["failure_streak"] < limit or not model.get("armed") or not model.get("previous"):
        return
    source, target = model["active"], model["previous"]
    model["active"], model["previous"] = target, source
    state_id = s.new_state_id(model)
    model["armed"] = False
    rollback_id = f"auto-{state_id}"
    model["activation_id"] = rollback_id
    model["last_rollback"] = {
        "rollback_id": rollback_id,
        "kind": "automatic",
        "reason": f"failure_streak={model['failure_streak']}>=rollback_failures={limit}",
        "from": dict(source),
        "to": dict(target),
        "at": c.utcnow(),
    }
    log.warning("automatic rollback %s -> %s", source, target)


# --------------------------------------------------------------- loops -----
def read_loop(stream: str, handle) -> None:
    client = redis.Redis(host=c.REDIS_HOST, port=c.REDIS_PORT, decode_responses=True,
                         socket_timeout=30, socket_connect_timeout=5)
    while True:
        try:
            d.ensure_groups(client)
            break
        except Exception as error:  # noqa: BLE001
            log.warning("redis not ready: %s", error)
            time.sleep(1)
    backlog = True
    cursor = "0"
    claim_from = "0-0"
    while True:
        try:
            if backlog:
                # 1) own pending entries (previous run of this consumer), ascending IDs
                reply = client.xreadgroup(c.GROUP, c.CONSUMER, {stream: cursor}, count=200)
                raw = reply[0][1] if reply else []
                if raw:
                    cursor = raw[-1][0]
                    entries = [(rid, f) for rid, f in raw if f]
                else:
                    # 2) pending entries of any other consumer
                    claimed = client.xautoclaim(stream, c.GROUP, c.CONSUMER, min_idle_time=0,
                                                start_id=claim_from, count=200)
                    next_id = claimed[0] if claimed else "0-0"
                    entries = [(rid, f) for rid, f in (claimed[1] if claimed else []) if f]
                    if next_id in ("0-0", b"0-0") or not entries:
                        backlog = False
                    claim_from = next_id if isinstance(next_id, str) else "0-0"
            else:
                reply = client.xreadgroup(c.GROUP, c.CONSUMER, {stream: ">"}, count=500, block=1000)
                entries = [(rid, f) for rid, f in (reply[0][1] if reply else []) if f]
            if entries:
                handle(client, entries)
        except redis.ResponseError as error:
            if "NOGROUP" in str(error):
                d.ensure_groups(client)
                backlog, cursor, claim_from = True, "0", "0-0"
                continue
            log.exception("stream %s: %s", stream, error)
            time.sleep(1)
            backlog, cursor, claim_from = True, "0", "0-0"  # re-read what this consumer holds
        except Exception as error:  # noqa: BLE001
            log.exception("stream %s: %s", stream, error)
            time.sleep(1)
            backlog, cursor, claim_from = True, "0", "0-0"


def handle_requests(client: redis.Redis, entries) -> None:
    for rid, fields in entries:
        for attempt in range(ATTEMPTS):
            try:
                handle_request(client, rid, fields)
                break
            except Exception as error:  # noqa: BLE001 - never strand the rest of the read
                log.warning("request %s attempt %d failed: %s", rid, attempt + 1, error)
                time.sleep(0.2 * (attempt + 1))
        else:
            raw = parse_payload(fields)
            request_id = raw.get("request_id") if isinstance(raw, dict) and isinstance(
                raw.get("request_id"), str) else None
            with s.tx() as conn:
                task = conn.execute("SELECT rid FROM tasks WHERE request_id=?", (request_id,)).fetchone()
                if task is not None and task[0] == rid:
                    continue  # choice is fixed: the retry loop completes it
                if not s.journal_has(conn, c.REQUESTS_STREAM, rid):
                    s.add_counters(conn, {"requests_invalid": 1})
                    s.add_rejection(conn, rid, "request", "invalid_request", None, request_id, None)
                    s.journal_add(conn, c.REQUESTS_STREAM, rid, "invalid_request")
            client.xack(c.REQUESTS_STREAM, c.GROUP, rid)


def retry_loop() -> None:
    while True:
        time.sleep(1.0)
        try:
            conn = s.connect()
            rows = conn.execute(
                "SELECT t.request_id, t.model_name, t.model_version FROM tasks t "
                "LEFT JOIN forecasts f ON f.request_id = t.request_id WHERE f.request_id IS NULL "
                "ORDER BY t.created_at"
            ).fetchall()
            probes: set[tuple[str, str]] = set()
            now = time.monotonic()
            for row in rows:
                key = (row[1], row[2])
                if row[1] is not None and now - FAILED_AT.get(key, -1e9) < 10:
                    # version recently failed: one probe per cycle, the rest wait for it
                    if key in probes:
                        continue
                    probes.add(key)
                submit(row[0])
        except Exception as error:  # noqa: BLE001
            log.exception("retry loop: %s", error)


# ------------------------------------------------------------- control -----
def control_router() -> Router:
    router = Router()

    def pause(request):
        body = request.json()
        if not isinstance(body, dict) or body.get("point") not in POINTS:
            raise ApiError("invalid_request", "point must be one of " + ", ".join(POINTS))
        point = body["point"]
        allowed = {"point", "kind"}
        if set(body) - allowed:
            raise ApiError("invalid_request", "unexpected fields")
        if point == "after_receive":
            if body.get("kind") not in ("event", "forecast"):
                raise ApiError("invalid_request", "kind must be event or forecast")
            kind = body["kind"]
        else:
            kind = POINTS[point]
        return PAUSE.arm(point, kind)

    router.add("POST", "/pause", pause)
    router.add("GET", "/pause", lambda _r: PAUSE.status())
    router.add("POST", "/resume", lambda _r: PAUSE.resume())
    router.add("GET", "/health", lambda _r: {"status": "ok"})
    return router


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    s.connect()
    control = serve(control_router(), CONTROL_PORT)
    threading.Thread(target=control.serve_forever, daemon=True).start()
    threading.Thread(target=read_loop, args=(c.EVENTS_STREAM, process_events), daemon=True).start()
    threading.Thread(target=read_loop, args=(c.REQUESTS_STREAM, handle_requests), daemon=True).start()
    threading.Thread(target=retry_loop, daemon=True).start()
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
