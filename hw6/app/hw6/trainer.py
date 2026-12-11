"""trainer: runs train_entrypoint for POST /admin/retrain (no validation mount).

Builds a clean input directory from the course training corpus plus matured
state events (date < closed_until), minus validation pairs, runs the entrypoint
with HW6_PUBLISH=0 inside a 5-minute budget, then verifies hashes, registers the
MLflow run and publishes the version atomically (publish.py).
"""

from __future__ import annotations

import json
import logging
import os
import shlex
import shutil
import subprocess
import threading
import uuid
from datetime import date
from pathlib import Path

from . import common as c
from . import state as s
from .httpd import ApiError, Router, serve
from .publish import PublishError, publish

log = logging.getLogger("hw6.trainer")
PORT = int(c.env("HW6_TRAINER_PORT", "8095"))
BUDGET = float(c.env("HW6_TRAIN_BUDGET_SECONDS", "300"))
LOCK = threading.Lock()


def entrypoint() -> str:
    for path in (Path(c.env("HW6_PROJECT_MANIFEST", "/app/manifest.json")),):
        try:
            return json.loads(path.read_text(encoding="utf-8"))["train_entrypoint"]
        except (OSError, ValueError, KeyError):
            continue
    return "python -m hw6.train"


def build_input(target: Path, exclude: list[list[str]]) -> int:
    (target / "train").mkdir(parents=True)
    for name in ("request.json", "slices.json"):
        shutil.copy2(c.INPUT_DIR / name, target / name)
    if (c.INPUT_DIR / "candidates").is_dir():
        shutil.copytree(c.INPUT_DIR / "candidates", target / "candidates")
    names, zones, zone_to_slice = c.slices()
    skip = set()
    for item in exclude or []:
        if isinstance(item, list) and len(item) == 2 and item[0] in zones:
            skip.add((names.index(item[0]), item[1]))

    def excluded(zone: int, day: str) -> bool:
        if zone not in zone_to_slice:
            return True
        week = c.week_start(date.fromisoformat(day)).isoformat()
        return (zone_to_slice[zone], week) in skip

    seen: set[tuple[int, str]] = set()
    written = 0
    with open(target / "train" / "events.jsonl", "w", encoding="utf-8") as out:
        source = c.INPUT_DIR / "train" / "events.jsonl"
        if source.is_file():
            with open(source, encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        event = json.loads(line)
                        key = (int(event["zone_id"]), str(event["date"]))
                    except (ValueError, KeyError, TypeError):
                        continue
                    if key in seen or excluded(*key):
                        continue
                    seen.add(key)
                    out.write(line + "\n")
                    written += 1
        conn = s.connect()
        _, closed_until = s.get_time(conn)
        rows = conn.execute("SELECT zone, day, trip_count FROM daily WHERE day < ? ORDER BY day, zone",
                            (closed_until.isoformat(),)).fetchall()
        for zone, day, count in rows:
            key = (int(zone), day)
            if key in seen or excluded(*key):
                continue
            seen.add(key)
            out.write(json.dumps({"event_id": f"s-{zone}-{day}", "zone_id": zone, "date": day,
                                  "trip_count": count}) + "\n")
            written += 1
    return written


def train(request) -> dict:
    body = request.json(allow_empty=True)
    if not isinstance(body, dict):
        raise ApiError("invalid_request", "body must be an object")
    trigger = body.get("trigger") if body.get("trigger") in ("auto", "manual", "probe") else "manual"
    with LOCK:
        job = c.MODELS_DIR / ".work" / uuid.uuid4().hex
        input_dir, stage = job / "input", job / "stage"
        try:
            stage.mkdir(parents=True)
            events = build_input(input_dir, body.get("exclude") or [])
            env = dict(os.environ, HW6_INPUT_DIR=str(input_dir), HW6_MODEL_OUT=str(c.MODELS_DIR),
                       HW6_WORK_DIR=str(stage), HW6_PUBLISH="0", HW6_TRIGGER=trigger)
            try:
                proc = subprocess.run(["sh", "-c", entrypoint()], env=env, capture_output=True, text=True,
                                      timeout=BUDGET, cwd="/app" if Path("/app").is_dir() else None)
            except subprocess.TimeoutExpired:
                return {"ok": False, "error": "training budget exceeded"}
            if proc.returncode != 0:
                log.warning("pipeline failed: %s", proc.stderr[-2000:])
                return {"ok": False, "error": f"exit code {proc.returncode}", "stderr": proc.stderr[-500:]}
            try:
                result = publish(stage, c.MODELS_DIR, trigger)
            except (PublishError, OSError, ValueError) as error:
                return {"ok": False, "error": str(error)}
            result.update(ok=True, events=events)
            return result
        finally:
            shutil.rmtree(job, ignore_errors=True)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    router = Router()
    router.add("POST", "/train", train)
    router.add("GET", "/health", lambda _r: {"status": "ok"})
    log.info("trainer on %s, entrypoint %s", PORT, shlex.quote(entrypoint()))
    serve(router, PORT).serve_forever()


if __name__ == "__main__":
    main()
