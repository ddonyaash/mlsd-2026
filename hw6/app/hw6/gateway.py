"""gateway: the only published port (8080) — API of contract hw6-forecast-v1."""

from __future__ import annotations

import json
import logging
import math
import threading
import uuid
from datetime import date
from typing import Any

from . import common as c
from . import domain as d
from . import state as s
from .httpd import ApiError, Response, Router, serve

log = logging.getLogger("hw6.gateway")
ADMIN = threading.RLock()
REQUEST_FIELDS = {"request_id", "slice", "as_of"}
REJECTION_REASONS = {"invalid_event", "conflict", "closed_past", "invalid_request"}


def bad(message: str) -> ApiError:
    return ApiError("invalid_request", message)


def exact_strings(body: Any, required: set[str], optional: set[str] = frozenset()) -> dict[str, Any]:
    if not isinstance(body, dict):
        raise bad("body must be a JSON object")
    keys = set(body)
    if not required <= keys or keys - required - set(optional):
        raise bad(f"fields must be {sorted(required)} (+ optional {sorted(optional)})")
    for key in keys:
        if key in required or key in optional:
            if key == "initial":
                continue
            if not isinstance(body[key], str):
                raise bad(f"{key} must be a string")
    return body


# ------------------------------------------------------------- health -----
def health(_request):
    not_ready = Response(503, {"status": "not_ready"})
    try:
        if not d.groups_exist():
            return not_ready
    except Exception:  # noqa: BLE001
        return not_ready
    with s.read() as conn:
        model = s.get_model(conn)
    active = model.get("active")
    if not active or d.address(active["model_name"], active["model_version"], max_age=0) is None:
        return not_ready
    return {"status": "ok", "model_name": active["model_name"], "model_version": active["model_version"]}


# --------------------------------------------------------------- time -----
def should_retrain(evaluated: dict[str, Any], model: dict[str, Any]) -> bool:
    pol = evaluated["policy"]
    active = model.get("active")
    if not pol.get("retrain_enabled", True) or not active:
        return False
    version = (active["model_name"], active["model_version"])
    if d.window_matured(evaluated["rows"], version, evaluated["now"], evaluated["cal"]) < pol["min_matured"]:
        return False
    entry = evaluated["quality"].get(version[0], {}).get(version[1])
    return bool(entry and entry["mae"] is not None and entry["mae"] > pol["quality_threshold"])


def admin_time(request):
    body = exact_strings(request.json(), {"now", "closed_until"})
    now, closed_until = c.parse_day(body["now"]), c.parse_day(body["closed_until"])
    if now is None or closed_until is None:
        raise bad("now and closed_until must be YYYY-MM-DD")
    cal = c.calendar()
    health_info = d.stream_health()
    trigger = False
    with ADMIN:
        with s.tx() as conn:
            now0, closed0 = s.get_time(conn)
            if not (now >= now0 and closed_until >= closed0 and closed_until <= now <= cal["observed_until"]):
                raise bad("time must be monotonic and closed_until <= now <= observed_until")
            if (now, closed_until) != (now0, closed0):
                d.evaluate_input_quality(conn)
                s.kv_set(conn, "since", {"received": 0, "invalid_events": 0})
                s.set_time(conn, now, closed_until)
                evaluated = d.evaluate_state(conn, health_info)
                trigger = should_retrain(evaluated, s.get_model(conn))
        retrain = run_retrain("auto") if trigger else None
    return {"now": now.isoformat(), "closed_until": closed_until.isoformat(), "retrain": retrain}


# ------------------------------------------------------------- stream -----
def stream_status(_request):
    # Order matters: boundary first, then counters (same-transaction journal + counters
    # guarantee the counters include every record up to the boundary), then pending.
    last_event_id = d.boundary(c.EVENTS_STREAM)
    last_request_id = d.boundary(c.REQUESTS_STREAM)
    with s.read() as conn:
        now, closed_until = s.get_time(conn)
        counters = s.get_counters(conn)
    health_info = d.stream_health()
    out = {"now": now.isoformat(), "closed_until": closed_until.isoformat(),
           "events_pending": health_info["events_pending"], "requests_pending": health_info["requests_pending"]}
    out.update(counters)
    out["last_event_id"] = last_event_id
    out["last_request_id"] = last_request_id
    return out


def _single(query: dict[str, list[str]], name: str) -> str | None:
    values = query.get(name)
    if values is None:
        return None
    if len(values) != 1:
        raise bad(f"{name} given more than once")
    return values[0]


def rejections(request):
    q = request.query
    limit_raw = _single(q, "limit")
    limit = 100
    if limit_raw is not None:
        if not limit_raw.isdigit() or not 1 <= int(limit_raw) <= 1000:
            raise bad("limit must be an integer 1..1000")
        limit = int(limit_raw)
    kind = _single(q, "kind")
    if kind is not None and kind not in ("event", "request"):
        raise bad("kind must be event or request")
    reason = _single(q, "reason")
    if reason is not None and reason not in REJECTION_REASONS:
        raise bad("unknown reason")
    before = _single(q, "before")
    where, args = [], []
    if before is not None:
        rid, sep, bkind = before.rpartition(":")
        ms, _, sq = rid.partition("-")
        if not sep or bkind not in ("event", "request") or not ms.isdigit() or not sq.isdigit():
            raise bad("before must be <id>:<kind>")
        rank = 1 if bkind == "event" else 0
        where.append("(ms < ? OR (ms = ? AND (sq < ? OR (sq = ? AND rank < ?))))")
        args += [int(ms), int(ms), int(sq), int(sq), rank]
    if kind is not None:
        where.append("kind = ?")
        args.append(kind)
    if reason is not None:
        where.append("reason = ?")
        args.append(reason)
    sql = "SELECT rid, kind, reason, event_id, request_id, detail, at FROM rejections"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY ms DESC, sq DESC, rank DESC LIMIT ?"
    args.append(limit)
    with s.read() as conn:
        rows = conn.execute(sql, args).fetchall()
    return {"rejections": [
        {"id": r[0], "kind": r[1], "reason": r[2], "event_id": r[3], "request_id": r[4], "detail": r[5], "at": r[6]}
        for r in rows]}


# ----------------------------------------------------------- forecasts ----
def _check_item(item: Any) -> dict[str, str]:
    if not isinstance(item, dict) or set(item) != REQUEST_FIELDS or not all(
            isinstance(item[k], str) for k in REQUEST_FIELDS):
        raise bad("each item must be an object with string request_id, slice, as_of")
    return item


def forecast(request):
    item = _check_item(request.json())
    d.rds().xadd(c.REQUESTS_STREAM, {"payload": json.dumps(item)})
    return Response(202, {"request_id": item["request_id"], "status": "queued"})


def forecast_batch(request):
    body = request.json()
    if not isinstance(body, dict) or not {"items"} <= set(body) <= {"items", "batch_id"} \
            or not isinstance(body["items"], list):
        raise bad('body must be {"items": [...]}')
    if "batch_id" in body and (not isinstance(body["batch_id"], str) or not body["batch_id"]):
        raise bad("batch_id must be a non-empty string")
    items = [_check_item(item) for item in body["items"]]
    batch_id = body.get("batch_id") or "b-" + uuid.uuid4().hex[:16]
    results = []
    with s.read() as conn:
        for item in items:
            task = conn.execute("SELECT slice, as_of FROM tasks WHERE request_id=?",
                                (item["request_id"],)).fetchone()
            if task is None:
                status = "queued"
            elif task[0] == item["slice"] and c.parse_day(item["as_of"]) == date.fromisoformat(task[1]):
                done = conn.execute("SELECT 1 FROM forecasts WHERE request_id=?", (item["request_id"],)).fetchone()
                status = "ok" if done else "pending"
            else:
                status = "conflict"
            results.append({"request_id": item["request_id"], "status": status})
    # The version of a batch is bound to this POST only (batch_key is unique per call),
    # even if a client reuses a batch_id label.
    batch_key = "k-" + uuid.uuid4().hex
    pipe = d.rds().pipeline(transaction=True)
    for item in items:
        pipe.xadd(c.REQUESTS_STREAM, {"payload": json.dumps(item), "batch_id": batch_id, "batch_key": batch_key})
    pipe.execute()
    return Response(202, {"batch_id": batch_id, "results": results})


def get_forecast(request):
    request_id = request.params["request_id"]
    with s.read() as conn:
        row = conn.execute("SELECT body FROM forecasts WHERE request_id=?", (request_id,)).fetchone()
        if row is not None:
            return json.loads(row[0])
        task = conn.execute("SELECT 1 FROM tasks WHERE request_id=?", (request_id,)).fetchone()
    if task is not None:
        return {"request_id": request_id, "status": "pending"}
    raise ApiError("forecast_not_found", f"request_id {request_id} is not accepted")


def facts(request):
    q = request.query
    if set(q) - {"slice", "week"}:
        raise bad("only slice and week parameters are allowed")
    slice_name, week_raw = _single(q, "slice"), _single(q, "week")
    names = c.slices()[0]
    week = c.parse_day(week_raw)
    if slice_name not in names or week is None or week.weekday() != 0:
        raise bad("unknown slice or week is not a Monday")
    with s.read() as conn:
        now, closed_until = s.get_time(conn)
        value = s.demand(conn, names.index(slice_name), week)
    mature = s.matured(week, now, closed_until)
    return {"slice": slice_name, "week": week.isoformat(), "demand": value, "matured": mature,
            "label": value if mature else None}


# ------------------------------------------------------------ monitor -----
def monitor_report(_request):
    health_info = d.stream_health()
    with s.tx() as conn:
        evaluated = d.evaluate_state(conn, health_info)
        return d.report(conn, evaluated, health_info)


def monitor_alerts(_request):
    with s.read() as conn:
        return {"alerts": d.list_alerts(conn)}


def ack_alert(request):
    alert_id = request.params["alert_id"]
    with s.tx() as conn:
        row = conn.execute("SELECT * FROM alerts WHERE id=?", (alert_id,)).fetchone()
        if row is None:
            raise ApiError("alert_not_found", f"no alert {alert_id}")
        if row["status"] == "open":
            conn.execute("UPDATE alerts SET status='acknowledged', acked_at=? WHERE id=?", (c.utcnow(), alert_id))
            row = conn.execute("SELECT * FROM alerts WHERE id=?", (alert_id,)).fetchone()
        return d.alert_row(row)


def metrics(_request):
    return Response(200, d.metrics_text(), "text/plain; version=0.0.4")


# ------------------------------------------------------------- models -----
def model_dir(name: str, version: str):
    path = c.MODELS_DIR / name / version
    if "/" in name or "/" in version or name.startswith(".") or version.startswith("."):
        return None
    return path if (path / "manifest.json").is_file() and (path / "schema.json").is_file() else None


def idem_get(conn, scope: str, key: str):
    row = conn.execute("SELECT payload, response FROM idempotency WHERE scope=? AND key=?", (scope, key)).fetchone()
    return None if row is None else (json.loads(row[0]), json.loads(row[1]))


def idem_put(conn, scope: str, key: str, payload: Any, response: Any, extra: Any = None) -> None:
    conn.execute("INSERT INTO idempotency(scope, key, payload, response, extra) VALUES (?,?,?,?,?)",
                 (scope, key, json.dumps(payload, sort_keys=True), json.dumps(response),
                  json.dumps(extra) if extra is not None else None))


def binding(model: dict[str, Any], candidate_path, pol: dict[str, Any]) -> dict[str, Any]:
    active = model.get("active")
    active_path = model_dir(active["model_name"], active["model_version"]) if active else None
    cm = c.INPUT_DIR / "candidates" / "manifest.json"
    return {
        "state_id": model.get("state_id"),
        "delta": float(pol["delta"]),
        "validation": c.file_digest(c.validation_path()),
        "candidate": c.dir_digest(candidate_path) if candidate_path else None,
        "active": [active["model_name"], active["model_version"]] if active else None,
        "active_digest": c.dir_digest(active_path) if active_path else None,
        "fixture": c.file_digest(cm if cm.is_file() else None),
    }


def validation_vectors(order: list[str], records: list[dict[str, Any]], v_order: list[str]) -> list[list[float]]:
    if all(name in v_order for name in order):
        index = [v_order.index(name) for name in order]
        return [[float(r["features"][i]) for i in index] for r in records]
    names = c.slices()[0]
    cal = c.calendar()
    out = []
    with s.read() as conn:
        for r in records:
            as_of = date.fromisoformat(r["as_of"])
            hist = s.history(conn, names.index(r["slice"]), as_of, cal["observed_from"])
            out.append(c.vector_for(order, hist, as_of))
    return out


def evaluate_core(model_name: str, version: str, evaluation_id: str) -> dict[str, Any]:
    payload = {"model_name": model_name, "candidate_version": version}
    with s.read() as conn:
        stored = idem_get(conn, "evaluation", evaluation_id)
        model = s.get_model(conn)
    if stored is not None:
        if stored[0] != payload:
            raise ApiError("conflict", f"evaluation_id {evaluation_id} was used with another payload")
        return stored[1]
    candidate = model_dir(model_name, version)
    if candidate is None:
        raise ApiError("model_not_found", f"no model {model_name}/{version}")
    pol = c.policy()
    delta = float(pol["delta"])
    active = model.get("active")
    response = {"evaluation_id": evaluation_id, "model_name": model_name, "candidate_version": version,
                "active_model_name": active["model_name"] if active else None,
                "active_version": active["model_version"] if active else None,
                "decision": "reject", "mae_candidate": None, "mae_active": None, "delta": pol["delta"],
                "reason": None}
    c_order = c.load_schema(candidate)
    if c_order is None or not c.schema_compatible(c_order):
        raise ApiError("incompatible_model", "candidate schema cannot be built from system inputs")
    artifacts = [p for p in candidate.iterdir() if p.is_file() and p.name not in ("manifest.json", "schema.json")]
    vpath = c.validation_path()
    if not artifacts:
        response["reason"] = "missing_artifact"
    elif active is None or vpath is None:
        response["reason"] = "evaluation_error"
    else:
        a_dir = model_dir(active["model_name"], active["model_version"])
        a_order = c.load_schema(a_dir) if a_dir else None
        if a_order is None or not c.schema_compatible(a_order):
            raise ApiError("incompatible_model", "active schema cannot be built from system inputs")
        vdoc = json.loads(vpath.read_text(encoding="utf-8"))
        records = vdoc["records"]
        v_order = vdoc["schema"]["feature_order"]
        facts_ = [float(r["fact"]) for r in records]
        try:
            cand_values = [d.call_predict(model_name, version, v) for v in
                           validation_vectors(c_order, records, v_order)]
            act_values = [d.call_predict(active["model_name"], active["model_version"], v) for v in
                          validation_vectors(a_order, records, v_order)]
        except d.ModelUnavailable as error:
            raise ApiError("model_unavailable", str(error)) from None
        except d.Incompatible as error:
            raise ApiError("incompatible_model", str(error)) from None
        if not all(math.isfinite(v) and v >= 0 for v in cand_values):
            response["reason"] = "nan_value"
        else:
            mae_c = sum(abs(v - f) for v, f in zip(cand_values, facts_)) / len(facts_)
            mae_a = sum(abs(v - f) for v, f in zip(act_values, facts_)) / len(facts_)
            response["mae_candidate"], response["mae_active"] = mae_c, mae_a
            if mae_c <= mae_a - delta + 1e-9:
                response["decision"] = "admit"
            else:
                response["reason"] = "delta_not_met"
    with s.tx() as conn:
        again = idem_get(conn, "evaluation", evaluation_id)
        if again is not None:
            if again[0] != payload:
                raise ApiError("conflict", "evaluation_id reused")
            return again[1]
        current = s.get_model(conn)
        idem_put(conn, "evaluation", evaluation_id, payload, response, binding(model, candidate, pol))
        current["last_evaluation"] = response
        s.set_model(conn, current)
    return response


def admin_evaluate(request):
    body = exact_strings(request.json(), {"candidate_version", "evaluation_id"}, {"model_name"})
    with ADMIN:
        return evaluate_core(body.get("model_name") or c.PIPELINE_MODEL, body["candidate_version"],
                             body["evaluation_id"])


def fixture_ok(name: str, version: str, path) -> bool:
    manifest = c.candidates_manifest() or {}
    for entry in manifest.get("candidates") or []:
        if entry.get("role") == "fixture" and entry.get("model_name") == name \
                and str(entry.get("model_version")) == version:
            files = entry.get("files") or {}
            if not files:
                return False
            for fname, meta in files.items():
                fpath = path / fname
                if not fpath.is_file() or c.sha256_file(fpath) != meta.get("sha256"):
                    return False
            return True
    return False


def admin_activate(request):
    body = request.json()
    if not isinstance(body, dict):
        raise bad("body must be an object")
    exact_strings(body, {"model_name", "model_version", "activation_id"}, {"evaluation_id", "initial"})
    if "initial" in body and body["initial"] is not True:
        raise bad("initial must be true when present")
    payload = {k: body[k] for k in sorted(body)}
    name, version, activation_id = body["model_name"], body["model_version"], body["activation_id"]
    evaluation_id = body.get("evaluation_id")
    with ADMIN:
        with s.read() as conn:
            stored = idem_get(conn, "activation", activation_id)
        if stored is not None:
            if stored[0] != payload:
                raise ApiError("conflict", f"activation_id {activation_id} was used with another payload")
            return stored[1]
        if body.get("initial") is True:
            with s.read() as conn:
                if s.get_model(conn).get("active"):
                    raise ApiError("candidate_not_admitted", "initial activation with an active version")
        path = model_dir(name, version)
        if path is None:
            raise ApiError("model_not_found", f"no model {name}/{version}")
        pol = c.policy()
        with s.tx() as conn:
            model = s.get_model(conn)
            if body.get("initial") is True:
                if model.get("active"):
                    raise ApiError("candidate_not_admitted", "initial activation with an active version")
            elif evaluation_id is None:
                if not fixture_ok(name, version, path):
                    raise ApiError("candidate_not_admitted", "not a course fixture (role/hash)")
            else:
                row = conn.execute("SELECT payload, response, extra FROM idempotency WHERE scope='evaluation' "
                                   "AND key=?", (evaluation_id,)).fetchone()
                if row is None:
                    raise ApiError("candidate_not_admitted", "unknown evaluation_id")
                ev, bound = json.loads(row[1]), json.loads(row[2] or "null")
                if ev.get("decision") != "admit" or ev.get("model_name") != name \
                        or ev.get("candidate_version") != version:
                    raise ApiError("candidate_not_admitted", "evaluation does not admit this version")
                if bound != binding(model, path, pol):
                    raise ApiError("candidate_not_admitted", "evaluation is stale")
            new = {"model_name": name, "model_version": version}
            if model.get("active") and model["active"] != new:
                model["previous"] = model["active"]
            model["active"] = new
            state_id = s.new_state_id(model)
            model["activation_id"] = activation_id
            model["failure_streak"] = 0
            model["armed"] = True
            response = {"model_name": name, "model_version": version, "activation_id": activation_id,
                        "evaluation_id": evaluation_id if body.get("initial") is not True else None,
                        "state_id": state_id}
            if evaluation_id is None:
                response["evaluation_id"] = None
            s.set_model(conn, model)
            idem_put(conn, "activation", activation_id, payload, response)
        return response


def admin_rollback(request):
    body = exact_strings(request.json(), {"reason", "rollback_id"})
    payload = {"reason": body["reason"], "rollback_id": body["rollback_id"]}
    with ADMIN:
        with s.tx() as conn:
            stored = idem_get(conn, "rollback", body["rollback_id"])
            if stored is not None:
                if stored[0] != payload:
                    raise ApiError("conflict", "rollback_id was used with another payload")
                return stored[1]
            model = s.get_model(conn)
            if not model.get("previous") or not model.get("active"):
                raise ApiError("no_previous_version", "there is no previous version")
            source, target = model["active"], model["previous"]
            model["active"], model["previous"] = target, source
            state_id = s.new_state_id(model)
            model["armed"] = False
            model["activation_id"] = body["rollback_id"]
            model["last_rollback"] = {"rollback_id": body["rollback_id"], "kind": "manual",
                                      "reason": body["reason"], "from": dict(source), "to": dict(target),
                                      "at": c.utcnow()}
            response = {"rollback_id": body["rollback_id"], "model_name": target["model_name"],
                        "model_version": target["model_version"], "state_id": state_id,
                        "previous_version": source["model_version"], "previous_model_name": source["model_name"],
                        "last_rollback": model["last_rollback"]}
            s.set_model(conn, model)
            idem_put(conn, "rollback", body["rollback_id"], payload, response)
        return response


def get_model(_request):
    with s.read() as conn:
        model = s.get_model(conn)
    active, previous = model.get("active") or {}, model.get("previous") or {}
    return {
        "model_name": active.get("model_name"),
        "model_version": active.get("model_version"),
        "activation_id": model.get("activation_id"),
        "state_id": model.get("state_id"),
        "last_evaluation": model.get("last_evaluation"),
        "last_rollback": model.get("last_rollback"),
        "failure_streak": int(model.get("failure_streak") or 0),
        "previous_version": previous.get("model_version"),
        "previous_model_name": previous.get("model_name"),
    }


def get_components(_request):
    return {"components": d.components(max_age=0)}


# ------------------------------------------------------------ retrain -----
def retrain_result(**fields: Any) -> dict[str, Any]:
    base = {"run_id": None, "model_name": None, "candidate_version": None, "evaluation_id": None,
            "decision": "reject", "reason": None}
    base.update(fields)
    return base


def run_retrain(trigger: str) -> dict[str, Any]:
    if not c.policy().get("retrain_enabled", True):
        return retrain_result(reason="retrain_disabled")
    exclude = []
    vpath = c.validation_path()
    if vpath is not None:
        try:
            exclude = [[r["slice"], r["as_of"]] for r in json.loads(vpath.read_text(encoding="utf-8"))["records"]]
        except (OSError, ValueError, KeyError, TypeError):
            exclude = []
    try:
        result = c.http_json("POST", c.TRAINER_URL + "/train", {"trigger": trigger, "exclude": exclude},
                             timeout=360)
    except Exception as error:  # noqa: BLE001
        log.warning("trainer call failed: %s", error)
        result = {"ok": False}
    if not result.get("ok"):
        log.warning("training failed: %s", result.get("error"))
        return retrain_result(reason="training_failed")
    name, version, run_id = result["model_name"], result["model_version"], result.get("run_id")
    c.wait_for(lambda: d.address(name, version, max_age=0) is not None, timeout=30)
    evaluation_id = f"ev-{trigger}-{name}-{version}-{uuid.uuid4().hex[:6]}"
    out = retrain_result(run_id=run_id, model_name=name, candidate_version=version)
    try:
        ev = evaluate_core(name, version, evaluation_id)
    except ApiError as error:
        reason = {"model_unavailable": "incomplete_evaluation", "incompatible_model": "incompatible_schema",
                  "model_not_found": "missing_artifact"}.get(error.code, "evaluation_error")
        out["reason"] = reason
        return out
    out.update(evaluation_id=evaluation_id, decision=ev["decision"], reason=ev["reason"],
               mae_candidate=ev["mae_candidate"], mae_active=ev["mae_active"])
    return out


def admin_retrain(request):
    body = request.json(allow_empty=True)
    if not isinstance(body, dict) or body:
        raise bad("body must be {}")
    with ADMIN:
        return run_retrain("manual")


# -------------------------------------------------------------- pause -----
def pause_post(request):
    body = request.json()
    try:
        return c.http_json("POST", c.WORKER_URL + "/pause", body, timeout=5)
    except c.HttpError as error:
        err = (error.body or {}).get("error") if isinstance(error.body, dict) else None
        raise ApiError(err.get("code", "invalid_request") if err else "invalid_request",
                       err.get("message", "") if err else "", error.status) from None
    except Exception as error:  # noqa: BLE001
        raise ApiError("internal_error", f"stream-worker unreachable: {error}", 503) from None


def pause_get(_request):
    try:
        return c.http_json("GET", c.WORKER_URL + "/pause", timeout=5)
    except Exception:  # noqa: BLE001
        return {"armed": False, "kind": None, "paused_at": None, "detail": None}


def pause_resume(_request):
    try:
        c.http_json("POST", c.WORKER_URL + "/resume", {}, timeout=5)
    except Exception as error:  # noqa: BLE001
        raise ApiError("internal_error", f"stream-worker unreachable: {error}", 503) from None
    return {"status": "resumed"}


def router() -> Router:
    r = Router()
    r.add("GET", "/health", health)
    r.add("GET", "/livez", lambda _r: {"status": "alive"})
    r.add("POST", "/admin/time", admin_time)
    r.add("GET", "/stream/status", stream_status)
    r.add("GET", "/stream/rejections", rejections)
    r.add("POST", "/forecast", forecast)
    r.add("POST", "/forecast/batch", forecast_batch)
    r.add("GET", "/forecasts/{request_id}", get_forecast)
    r.add("GET", "/facts", facts)
    r.add("GET", "/monitor/report", monitor_report)
    r.add("GET", "/monitor/alerts", monitor_alerts)
    r.add("POST", "/monitor/alerts/{alert_id}/ack", ack_alert)
    r.add("GET", "/metrics", metrics)
    r.add("POST", "/admin/retrain", admin_retrain)
    r.add("POST", "/admin/evaluate", admin_evaluate)
    r.add("POST", "/admin/activate", admin_activate)
    r.add("POST", "/admin/rollback", admin_rollback)
    r.add("GET", "/model", get_model)
    r.add("GET", "/model/components", get_components)
    r.add("POST", "/admin/pause", pause_post)
    r.add("GET", "/admin/pause", pause_get)
    r.add("POST", "/admin/resume", pause_resume)
    return r


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    s.connect()
    try:
        d.ensure_groups()
    except Exception as error:  # noqa: BLE001
        log.warning("redis not ready yet: %s", error)
    port = int(c.env("HW6_GATEWAY_PORT", "8080"))
    log.info("gateway on %s", port)
    serve(router(), port).serve_forever()


if __name__ == "__main__":
    main()
