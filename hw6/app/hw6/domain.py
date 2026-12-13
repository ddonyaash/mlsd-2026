"""Monitoring, quality, drift, alerts, metrics and model-component access."""

from __future__ import annotations

import json
import math
import threading
import time
from datetime import date
from typing import Any

import redis

from . import common as c
from . import state as s

DRIFT_BINS = ((0, 0), (1, 999), (1000, 9999), (10000, 49999), (50000, None))
HISTOGRAM_UPPER = (0, 1000, 10000, 50000)
ALERT_KINDS = ("drift", "input_quality", "event_conflict", "stream_lag", "quality")
SEVERITY = {"drift": "critical"}
DRIFT_THRESHOLD = 0.20
DRIFT_MIN_N = 200
LAG_SECONDS = 120


class ModelUnavailable(Exception):
    pass


class Incompatible(Exception):
    pass


# -------------------------------------------------------------- redis -----
_redis_lock = threading.Lock()
_redis: redis.Redis | None = None


def rds() -> redis.Redis:
    global _redis
    with _redis_lock:
        if _redis is None:
            _redis = redis.Redis(host=c.REDIS_HOST, port=c.REDIS_PORT, decode_responses=True,
                                 socket_timeout=10, socket_connect_timeout=5, health_check_interval=30)
        return _redis


def ensure_groups(client: redis.Redis | None = None) -> None:
    client = client or rds()
    for stream in (c.EVENTS_STREAM, c.REQUESTS_STREAM):
        try:
            client.xgroup_create(stream, c.GROUP, id="0", mkstream=True)
        except redis.ResponseError as error:
            if "BUSYGROUP" not in str(error):
                raise


def groups_exist() -> bool:
    client = rds()
    for stream in (c.EVENTS_STREAM, c.REQUESTS_STREAM):
        try:
            groups = client.xinfo_groups(stream)
        except redis.ResponseError:
            return False
        if not any(g.get("name") == c.GROUP for g in groups):
            return False
    return True


def undelivered(stream: str) -> int:
    """Records already in the stream but not yet read by the group (XINFO GROUPS lag)."""
    client = rds()
    try:
        groups = client.xinfo_groups(stream)
    except redis.ResponseError:
        return 0
    group = next((g for g in groups if g.get("name") == c.GROUP), None)
    if group is None:
        return 0
    lag = group.get("lag")
    if isinstance(lag, int):
        return lag
    last = group.get("last-delivered-id") or "0-0"
    return len(client.xrange(stream, min="(" + last if last != "0-0" else "-", max="+", count=10000))


def pending_info(stream: str) -> tuple[int, float]:
    """Pending = delivered-but-unacknowledged + not-yet-delivered records, so that
    "pending = 0" never reports a boundary while records still wait in the stream."""
    client = rds()
    waiting = undelivered(stream)
    try:
        summary = client.xpending(stream, c.GROUP)
    except redis.ResponseError:
        return waiting, 0.0
    count = int(summary.get("pending") or 0)
    if not count:
        return waiting, 0.0
    try:
        entries = client.xpending_range(stream, c.GROUP, min="-", max="+", count=min(count, 1000))
    except redis.ResponseError:
        return count + waiting, 0.0
    idle = max((int(e.get("time_since_delivered") or 0) for e in entries), default=0)
    return count + waiting, idle / 1000.0


def stream_health() -> dict[str, Any]:
    ev, ev_idle = pending_info(c.EVENTS_STREAM)
    rq, rq_idle = pending_info(c.REQUESTS_STREAM)
    return {"events_pending": ev, "requests_pending": rq, "oldest_pending_idle_seconds": max(ev_idle, rq_idle)}


def boundary(stream: str) -> str:
    """Continuous boundary of terminal outcomes (largest ID with all ≤ it terminal)."""
    client = rds()
    conn = s.connect()
    key = "boundary:" + stream
    current = s.kv_get(conn, key, "0-0") or "0-0"
    start = current
    while True:
        lower = "(" + start if start != "0-0" else "-"
        try:
            entries = client.xrange(stream, min=lower, max="+", count=500)
        except redis.ResponseError:
            break
        if not entries:
            break
        ids = [e[0] for e in entries]
        marks = ",".join("?" * len(ids))
        done = {
            r[0]
            for r in conn.execute(f"SELECT rid FROM journal WHERE stream=? AND rid IN ({marks})", [stream, *ids])
        }
        stop = False
        for rid in ids:
            if rid in done:
                start = rid
            else:
                stop = True
                break
        if stop:
            break
    if start != current:
        try:
            with s.tx() as wconn:
                stored = s.kv_get(wconn, key, "0-0") or "0-0"
                if c.rid_key(start) > c.rid_key(stored):
                    s.kv_set(wconn, key, start)
        except Exception:  # noqa: BLE001 - cache only
            pass
    return start


# --------------------------------------------------------- components -----
_comp_cache: dict[str, Any] = {"at": 0.0, "value": {}}
_comp_lock = threading.Lock()


def components(max_age: float = 1.0) -> dict[str, dict[str, str]]:
    with _comp_lock:
        if time.monotonic() - _comp_cache["at"] <= max_age:
            return _comp_cache["value"]
    try:
        value = c.http_json("GET", c.MODEL_HOST_URL + "/components", timeout=3).get("components") or {}
    except Exception:  # noqa: BLE001
        value = {}
    with _comp_lock:
        _comp_cache.update(at=time.monotonic(), value=value)
    return value


def address(model_name: str, version: str, max_age: float = 1.0) -> str | None:
    return components(max_age).get(model_name, {}).get(version)


def call_predict(model_name: str, version: str, vector: list[float], request_id: str | None = None,
                 timeout: float = 3.0) -> float:
    addr = address(model_name, version)
    if addr is None:
        addr = address(model_name, version, max_age=0)
    if addr is None:
        raise ModelUnavailable(f"no component for {model_name}/{version}")
    headers = {"X-HW6-Request-Id": request_id} if request_id is not None else {}
    try:
        body = c.http_json("POST", f"http://{addr}/predict", {"features": vector}, headers=headers, timeout=timeout)
    except c.HttpError as error:
        if error.status == 409:
            raise Incompatible(str(error.body)) from None
        raise ModelUnavailable(f"HTTP {error.status}") from None
    except Exception as error:  # noqa: BLE001 - connection refused / reset / timeout
        raise ModelUnavailable(str(error)) from None
    value = body.get("value") if isinstance(body, dict) else None
    if not c.is_number(value):
        raise ModelUnavailable("bad component response")
    return float(value)


# -------------------------------------------------------------- drift -----
def bin_index(value: float) -> int:
    for index, (low, high) in enumerate(DRIFT_BINS):
        if value >= low and (high is None or value <= high):
            return index
    return len(DRIFT_BINS) - 1


def shares(counts: list[int]) -> list[float]:
    total = sum(counts)
    return [k / total for k in counts] if total else [0.0] * len(counts)


def histogram(values: list[float]) -> list[int]:
    counts = [0] * (len(HISTOGRAM_UPPER) + 1)
    for value in values:
        index = len(HISTOGRAM_UPPER)
        for position, upper in enumerate(HISTOGRAM_UPPER):
            if value <= upper:
                index = position
                break
        counts[index] += 1
    return counts


def drift(conn, now: date, closed_until: date, cal: dict[str, date]) -> dict[str, Any]:
    names = c.slices()[0]
    ref_until = cal["reference_until"]
    ref_from = s.window_start(ref_until)
    ref_weeks = c.full_weeks(max(ref_from, cal["observed_from"]), ref_until)
    cur_weeks = c.full_weeks(max(s.window_start(now), cal["observed_from"]), now)
    table = s.weekly_map(conn, ref_weeks + cur_weeks)

    def counts(weeks: list[date]) -> list[int]:
        out = [0] * 5
        for week in weeks:
            key = week.isoformat()
            for i in range(len(names)):
                out[bin_index(table.get((i, key), 0))] += 1
        return out

    ref_counts, cur_counts = counts(ref_weeks), counts(cur_weeks)
    n_ref, n_cur = len(names) * len(ref_weeks), len(names) * len(cur_weeks)
    ref_bins, cur_bins = shares(ref_counts), shares(cur_counts)
    statistic = None if n_ref == 0 or n_cur == 0 else 0.5 * sum(abs(a - b) for a, b in zip(ref_bins, cur_bins))
    frozen = closed_until >= ref_until
    window_end = cur_weeks[-1] + c.WEEK if cur_weeks else now
    closed = closed_until >= window_end
    if n_ref == 0 or n_cur == 0 or n_ref < DRIFT_MIN_N or n_cur < DRIFT_MIN_N:
        status = "insufficient_data"
    elif frozen and closed and statistic is not None and statistic >= DRIFT_THRESHOLD:
        status = "drift"
    else:
        status = "ok"
    return {
        "status": status,
        "statistic": statistic,
        "threshold": DRIFT_THRESHOLD,
        "min_observations": DRIFT_MIN_N,
        "reference": {"from": ref_from.isoformat(), "until": ref_until.isoformat(), "n": n_ref,
                      "bins": ref_bins, "frozen": frozen},
        "current": {"n": n_cur, "bins": cur_bins},
        "window_closed": closed,
    }


# ------------------------------------------------------------ quality -----
def forecast_rows(conn) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT request_id, model_name, model_version, slice, as_of, value FROM forecasts").fetchall()
    return [dict(r) for r in rows]


def labelled(conn, rows: list[dict[str, Any]], now: date, closed_until: date) -> list[dict[str, Any]]:
    names = c.slices()[0]
    index = {name: i for i, name in enumerate(names)}
    weeks = sorted({date.fromisoformat(r["as_of"]) for r in rows})
    mature_weeks = [w for w in weeks if s.matured(w, now, closed_until)]
    table = s.weekly_map(conn, mature_weeks)
    for row in rows:
        week = date.fromisoformat(row["as_of"])
        row["matured"] = s.matured(week, now, closed_until)
        row["label"] = table.get((index[row["slice"]], row["as_of"]), 0) if row["matured"] else None
    return rows


def quality(rows: list[dict[str, Any]], cal: dict[str, date], pol: dict[str, Any]) -> dict[str, Any]:
    grouped: dict[tuple[str, str], list[float]] = {}
    for row in rows:
        key = (row["model_name"], row["model_version"])
        grouped.setdefault(key, [])
        if row["matured"] and date.fromisoformat(row["as_of"]) >= cal["eval_from"]:
            grouped[key].append(abs(row["value"] - row["label"]))
    out: dict[str, dict[str, Any]] = {}
    for (name, version), errors in sorted(grouped.items()):
        n = len(errors)
        if n == 0:
            entry = {"n": 0, "mae": None, "rmse": None, "status": "not_assessed"}
        else:
            mae = sum(errors) / n
            rmse = math.sqrt(sum(e * e for e in errors) / n)
            if n < pol["min_matured"]:
                status = "insufficient_data"
            else:
                status = "ok" if mae <= pol["quality_threshold"] else "degraded"
            entry = {"n": n, "mae": mae, "rmse": rmse, "status": status}
        out.setdefault(name, {})[version] = entry
    return out


def window_matured(rows: list[dict[str, Any]], version: tuple[str, str], now: date, cal: dict[str, date]) -> int:
    start = s.window_start(now)
    count = 0
    for row in rows:
        if (row["model_name"], row["model_version"]) != version or not row["matured"]:
            continue
        week = date.fromisoformat(row["as_of"])
        if week >= cal["eval_from"] and start <= week < now:
            count += 1
    return count


def forecasts_summary(rows: list[dict[str, Any]]) -> dict[str, Any]:
    grouped: dict[tuple[str, str], list[float]] = {}
    for row in rows:
        grouped.setdefault((row["model_name"], row["model_version"]), []).append(row["value"])
    by_version: dict[str, dict[str, Any]] = {}
    for (name, version), values in sorted(grouped.items()):
        by_version.setdefault(name, {})[version] = {
            "count": len(values),
            "mean_value": sum(values) / len(values),
            "histogram": histogram(values),
        }
    return {"total": len(rows), "by_version": by_version}


# ------------------------------------------------------------- alerts -----
def open_alert(conn, kind: str, reason: str) -> bool:
    if conn.execute("SELECT 1 FROM alerts WHERE kind=? AND status='open'", (kind,)).fetchone():
        return False
    seq = (conn.execute("SELECT COALESCE(MAX(seq), 0) FROM alerts").fetchone()[0] or 0) + 1
    conn.execute(
        "INSERT INTO alerts(seq, id, kind, severity, reason, opened_at, status, acked_at) "
        "VALUES (?,?,?,?,?,?, 'open', NULL)",
        (seq, f"{kind}-{seq}", kind, SEVERITY.get(kind, "warning"), reason, c.utcnow()),
    )
    return True


def alert_row(row) -> dict[str, Any]:
    return {k: row[k] for k in ("id", "kind", "severity", "reason", "opened_at", "status", "acked_at")}


def list_alerts(conn) -> list[dict[str, Any]]:
    return [alert_row(r) for r in conn.execute("SELECT * FROM alerts ORDER BY seq DESC")]


def open_kinds(conn) -> set[str]:
    return {r[0] for r in conn.execute("SELECT DISTINCT kind FROM alerts WHERE status='open'")}


def evaluate_stream_lag(conn, health: dict[str, Any] | None = None) -> None:
    health = health or stream_health()
    idle = health["oldest_pending_idle_seconds"]
    if idle >= LAG_SECONDS:
        open_alert(conn, "stream_lag", f"oldest_pending_idle_seconds={idle:.0f}>={LAG_SECONDS}")


def evaluate_input_quality(conn) -> None:
    since = s.get_since(conn)
    if since["received"] >= 20 and since["invalid_events"] / since["received"] >= 0.05:
        open_alert(conn, "input_quality",
                   f"invalid_events={since['invalid_events']}/received={since['received']}>=5%")


def evaluate_state(conn, health: dict[str, Any] | None = None) -> dict[str, Any]:
    """drift, stream_lag, event_conflict, quality — by the current state (§12)."""
    cal = c.calendar()
    pol = c.policy()
    now, closed_until = s.get_time(conn)
    d = drift(conn, now, closed_until, cal)
    if d["status"] == "drift":
        open_alert(conn, "drift", f"half_l1={d['statistic']:.4f}>={DRIFT_THRESHOLD}")
    evaluate_stream_lag(conn, health)
    counters = s.get_counters(conn)
    cursor = counters["conflicts"] + counters["requests_conflict"]
    stored = int(s.kv_get(conn, "conflict_cursor", 0) or 0)
    if cursor > stored:
        open_alert(conn, "event_conflict", f"conflicts+requests_conflict={cursor}>{stored}")
    s.kv_set(conn, "conflict_cursor", cursor)
    rows = labelled(conn, forecast_rows(conn), now, closed_until)
    q = quality(rows, cal, pol)
    model = s.get_model(conn)
    active = model.get("active")
    if active:
        entry = q.get(active["model_name"], {}).get(active["model_version"])
        if entry and entry["n"] >= pol["min_matured"] and entry["mae"] is not None \
                and entry["mae"] > pol["quality_threshold"]:
            open_alert(conn, "quality",
                       f"mae={entry['mae']:.1f}>{pol['quality_threshold']},n={entry['n']}")
    return {"drift": d, "rows": rows, "quality": q, "now": now, "closed_until": closed_until,
            "cal": cal, "policy": pol, "counters": counters}


# ------------------------------------------------------------- report -----
def report(conn, evaluated: dict[str, Any], health: dict[str, Any]) -> dict[str, Any]:
    counters = evaluated["counters"]
    rows = evaluated["rows"]
    matured_count = sum(1 for r in rows if r["matured"])
    input_quality = {k: counters[k] for k in s.COUNTERS[:6]}
    input_quality["since_last_advance"] = s.get_since(conn)
    return {
        "now": evaluated["now"].isoformat(),
        "closed_until": evaluated["closed_until"].isoformat(),
        "input_quality": input_quality,
        "drift": evaluated["drift"],
        "forecasts": forecasts_summary(rows),
        "stream_health": health,
        "labels": {"matured": matured_count, "immature": len(rows) - matured_count},
        "quality": {"by_version": evaluated["quality"]},
    }


# ------------------------------------------------------------ metrics -----
def _esc(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def metrics_text() -> str:
    conn = s.connect()
    health = stream_health()
    with s.read() as rconn:
        cal = c.calendar()
        pol = c.policy()
        now, closed_until = s.get_time(rconn)
        counters = s.get_counters(rconn)
        rows = labelled(rconn, forecast_rows(rconn), now, closed_until)
        q = quality(rows, cal, pol)
        d = drift(rconn, now, closed_until, cal)
        kinds = {k: 0 for k in ALERT_KINDS}
        for r in rconn.execute("SELECT kind, COUNT(*) FROM alerts WHERE status='open' GROUP BY kind"):
            kinds[r[0]] = r[1]
    del conn
    lines = [
        "# HELP hw6_events_total Stream events by terminal outcome.",
        "# TYPE hw6_events_total counter",
    ]
    for kind, key in (("accepted", "attributed_new"), ("invalid_event", "invalid_events"),
                      ("conflict", "conflicts"), ("closed_past", "closed_past_rejected"),
                      ("duplicate", "duplicates")):
        lines.append(f'hw6_events_total{{kind="{kind}"}} {counters[key]}')
    lines += ["# HELP hw6_forecasts_total Saved forecasts by version.", "# TYPE hw6_forecasts_total counter"]
    per_version: dict[tuple[str, str], int] = {}
    per_slice: dict[tuple[str, str, str], list[float]] = {}
    for row in rows:
        key = (row["model_name"], row["model_version"])
        per_version[key] = per_version.get(key, 0) + 1
        per_slice.setdefault((row["slice"], *key), []).append(row["value"])
    for (name, version), count in sorted(per_version.items()):
        lines.append(f'hw6_forecasts_total{{model_name="{_esc(name)}",version="{_esc(version)}"}} {count}')
    lines += ["# HELP hw6_forecast_value Saved forecast values.", "# TYPE hw6_forecast_value histogram"]
    for (slc, name, version), values in sorted(per_slice.items()):
        labels = f'slice="{_esc(slc)}",model_name="{_esc(name)}",version="{_esc(version)}"'
        for upper in HISTOGRAM_UPPER:
            lines.append(f'hw6_forecast_value_bucket{{{labels},le="{upper}"}} {sum(1 for v in values if v <= upper)}')
        lines.append(f'hw6_forecast_value_bucket{{{labels},le="+Inf"}} {len(values)}')
        lines.append(f"hw6_forecast_value_sum{{{labels}}} {sum(values)}")
        lines.append(f"hw6_forecast_value_count{{{labels}}} {len(values)}")
    lines += ["# HELP hw6_quality_mae Cumulative MAE of matured forecasts.", "# TYPE hw6_quality_mae gauge"]
    for name, versions in sorted(q.items()):
        for version, entry in sorted(versions.items()):
            if entry["mae"] is not None:
                lines.append(f'hw6_quality_mae{{model_name="{_esc(name)}",version="{_esc(version)}"}} {entry["mae"]}')
    lines += ["# HELP hw6_drift_statistic Half-L1 drift statistic.", "# TYPE hw6_drift_statistic gauge"]
    if d["statistic"] is not None:
        lines.append(f"hw6_drift_statistic {d['statistic']}")
    lines += ["# HELP hw6_pending Pending stream records.", "# TYPE hw6_pending gauge",
              f'hw6_pending{{stream="events"}} {health["events_pending"]}',
              f'hw6_pending{{stream="requests"}} {health["requests_pending"]}',
              "# HELP hw6_alerts_open Open alerts by kind.", "# TYPE hw6_alerts_open gauge"]
    for kind in ALERT_KINDS:
        lines.append(f'hw6_alerts_open{{kind="{kind}"}} {kinds[kind]}')
    return "\n".join(lines) + "\n"


def dumps(value: Any) -> str:
    return json.dumps(value, sort_keys=True)
