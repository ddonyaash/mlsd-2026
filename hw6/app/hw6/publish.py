"""System step after the pipeline: verify staging, MLflow run, atomic publish."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

from . import common as c


class PublishError(Exception):
    pass


def verify_stage(work_dir: Path) -> tuple[str, str, Path, dict[str, Any]]:
    names = [p for p in work_dir.iterdir() if p.is_dir()]
    if len(names) != 1:
        raise PublishError(f"expected one model directory in staging, found {len(names)}")
    versions = [p for p in names[0].iterdir()]
    if len(versions) != 1 or not versions[0].is_dir():
        raise PublishError("expected exactly one version directory")
    path = versions[0]
    files = sorted(p.name for p in path.iterdir())
    if len(files) != 3 or "manifest.json" not in files or "schema.json" not in files:
        raise PublishError(f"version directory must hold three files incl. manifest/schema: {files}")
    manifest = json.loads((path / "manifest.json").read_text(encoding="utf-8"))
    if manifest.get("model_name") != names[0].name or str(manifest.get("model_version")) != path.name:
        raise PublishError("manifest model_name/model_version do not match directories")
    listed = manifest.get("files") or {}
    if set(listed) != set(files) - {"manifest.json"}:
        raise PublishError("manifest files do not match directory content")
    for name, meta in listed.items():
        if c.sha256_file(path / name) != meta.get("sha256") or (path / name).stat().st_size != meta.get("bytes"):
            raise PublishError(f"hash mismatch for {name}")
    if c.load_schema(path) is None:
        raise PublishError("schema.json has no feature_order")
    return names[0].name, path.name, path, manifest


def _mlflow(method: str, path: str, body: Any = None) -> Any:
    return c.http_json(method, c.MLFLOW_URL.rstrip("/") + "/api/2.0/mlflow/" + path, body, timeout=15)


def mlflow_run(manifest: dict[str, Any], trigger: str) -> str | None:
    try:
        try:
            experiment = _mlflow("GET", "experiments/get-by-name?experiment_name=hw6")["experiment"]
            experiment_id = experiment["experiment_id"]
        except c.HttpError:
            experiment_id = _mlflow("POST", "experiments/create", {"name": "hw6"})["experiment_id"]
        now = int(time.time() * 1000)
        tags = {
            "hw6.model_name": manifest["model_name"],
            "hw6.model_version": str(manifest["model_version"]),
            "hw6.window_from": str(manifest.get("window_from")),
            "hw6.window_until": str(manifest.get("window_until")),
            "hw6.mae_train": str(manifest.get("mae_train")),
            "hw6.trigger": trigger,
        }
        run = _mlflow("POST", "runs/create", {
            "experiment_id": experiment_id,
            "start_time": now,
            "run_name": f"{manifest['model_name']}-{manifest['model_version']}",
            "tags": [{"key": k, "value": v} for k, v in tags.items()],
        })["run"]
        run_id = run["info"]["run_id"]
        if isinstance(manifest.get("mae_train"), (int, float)):
            _mlflow("POST", "runs/log-metric", {"run_id": run_id, "key": "mae_train",
                                               "value": float(manifest["mae_train"]), "timestamp": now, "step": 0})
        _mlflow("POST", "runs/update", {"run_id": run_id, "status": "FINISHED", "end_time": int(time.time() * 1000)})
        return run_id
    except Exception:  # noqa: BLE001 - MLflow is observation, not a gate
        return None


def publish(work_dir: Path, model_out: Path, trigger: str) -> dict[str, Any]:
    name, version, path, manifest = verify_stage(work_dir)
    target = model_out / name / version
    if target.exists():
        raise PublishError(f"version collision: {target} exists")
    run_id = mlflow_run(manifest, trigger)
    if run_id:
        manifest["run_id"] = run_id
        (path / "manifest.json").write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    (model_out / name).mkdir(parents=True, exist_ok=True)
    try:
        os.rename(path, target)  # atomic on the same filesystem; fails if target appeared
    except OSError as error:
        raise PublishError(f"publish failed: {error}") from None
    try:
        path.parent.rmdir()
    except OSError:
        pass
    return {"model_name": name, "model_version": version, "run_id": run_id, "published": str(target)}
