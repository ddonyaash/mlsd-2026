"""Регистрация предоставленных моделей models/<name>/<version>/ в MLflow (§1, §3.4).

Без обучения: артефакты сверяются с manifest.json (SHA-256) и логируются как
есть. Версия в MLflow — имя каталога <version>; уже зарегистрированная версия
пропускается, поэтому повторный `docker compose up` новых версий не создаёт.

Запуск: python -m hw5.register /models
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import time
from pathlib import Path

ARTIFACTS = ("pipeline.joblib", "schema.json", "manifest.json")
EXPERIMENT = "hw5-provided-models"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def verify(version_dir: Path) -> None:
    manifest = json.loads((version_dir / "manifest.json").read_text(encoding="utf-8"))
    for name, meta in manifest.get("files", {}).items():
        expected = meta["sha256"] if isinstance(meta, dict) else meta
        actual = sha256(version_dir / name)
        if actual != expected:
            raise SystemExit(f"{version_dir}/{name}: sha256 {actual} != manifest {expected}")


def version_dirs(models_root: Path) -> list[tuple[str, str, Path]]:
    found = []
    for model_dir in sorted(p for p in models_root.iterdir() if p.is_dir()):
        versions = [p for p in model_dir.iterdir() if p.is_dir() and (p / "pipeline.joblib").is_file()]
        for version_dir in sorted(versions, key=lambda p: (len(p.name), p.name)):
            found.append((model_dir.name, version_dir.name, version_dir))
    return found


def register(models_root: Path) -> None:
    import mlflow
    from mlflow.exceptions import MlflowException
    from mlflow.tracking import MlflowClient

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    client = MlflowClient()
    for attempt in range(60):
        try:
            client.search_registered_models(max_results=1)
            break
        except Exception as error:  # noqa: BLE001 - MLflow поднимается
            print(f"MLflow not ready ({attempt}): {error}", flush=True)
            time.sleep(3)
    experiment = mlflow.set_experiment(EXPERIMENT)

    for name, version, version_dir in version_dirs(models_root):
        verify(version_dir)
        try:
            client.create_registered_model(name)
        except MlflowException:
            pass  # уже есть
        existing = {v.version for v in client.search_model_versions(f"name='{name}'")}
        if version in existing:
            print(f"{name} v{version}: уже зарегистрирована", flush=True)
            continue
        with mlflow.start_run(experiment_id=experiment.experiment_id, run_name=f"{name}-v{version}") as run:
            mlflow.set_tags({"source": "hw5/models", "model_name": name, "model_version": version})
            for artifact in ARTIFACTS:
                mlflow.log_artifact(str(version_dir / artifact))
            run_id = run.info.run_id
        created = client.create_model_version(name=name, source=f"runs:/{run_id}/", run_id=run_id)
        if str(created.version) != version:
            print(f"ВНИМАНИЕ: {name}: MLflow выдал версию {created.version}, каталог {version}", flush=True)
        print(f"{name} v{created.version}: зарегистрирована", flush=True)


if __name__ == "__main__":
    register(Path(sys.argv[1] if len(sys.argv) > 1 else "/models"))
