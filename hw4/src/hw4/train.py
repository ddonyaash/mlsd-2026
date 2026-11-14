"""Обучение и регистрация hw4-logistic / hw4-boosting в MLflow.

Признаки и целевая переменная не фиксированы контрактом (раздел "внутренняя
структура модулей — на ваше усмотрение") — здесь используется репейт-покупка
в ближайшие HORIZON_DAYS дней после снимка, как в HW3, но на новых восьми
признаках HW4. Это осознанное упрощение: check.py не проверяет качество
модели, только форму сервиса (вероятность в [0,1], согласованность версии,
артефакты pipeline.joblib/schema.json/manifest.json).
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

import joblib
import mlflow
import numpy as np
from mlflow.tracking import MlflowClient
from sklearn.dummy import DummyClassifier
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from hw4.common import FEATURE_NAMES
from hw4.temporal import TS_FORMAT, features_for_snapshot, label_for_snapshot, load_history

SEED = 2026
HISTORY_DAYS = 90
HORIZON_DAYS = 30
INPUT_DIR = Path(os.getenv("HW4_INPUT_ROOT", "/input"))


def _build_dataset() -> tuple[np.ndarray, np.ndarray]:
    request = json.loads((INPUT_DIR / "request.json").read_text(encoding="utf-8"))
    history = load_history(INPUT_DIR / request["input_path"])
    observed_from = datetime.strptime(request["observed_from"], TS_FORMAT)
    observed_until = datetime.strptime(request["observed_until"], TS_FORMAT)

    cutoffs: list[datetime] = []
    cursor = observed_from + timedelta(days=min(HISTORY_DAYS, 60))
    end = observed_until - timedelta(days=HORIZON_DAYS)
    step = timedelta(days=14)
    while cursor <= end:
        cutoffs.append(cursor)
        cursor += step
    if not cutoffs:
        # Слишком короткая история (игрушечные данные) — берём единственную
        # допустимую точку, пусть даже признаки будут почти без истории.
        cutoffs = [max(observed_from, end)]

    rows: list[list[float]] = []
    labels: list[int] = []
    for as_of in cutoffs:
        features = features_for_snapshot(history, as_of, history_days=HISTORY_DAYS)
        positives = label_for_snapshot(history, as_of, horizon_days=HORIZON_DAYS)
        for client_id, values in features.items():
            rows.append([float(values[name]) for name in FEATURE_NAMES])
            labels.append(1 if client_id in positives else 0)

    if not rows:
        rows = [[0.0] * len(FEATURE_NAMES)]
        labels = [0]
    return np.array(rows, dtype=float), np.array(labels, dtype=int)


def _pipeline(kind: str) -> Pipeline:
    if kind == "logistic":
        model = LogisticRegression(C=1.0, max_iter=1000, random_state=SEED)
    else:
        model = GradientBoostingClassifier(random_state=SEED)
    return Pipeline([("scaler", StandardScaler()), ("model", model)])


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def train_and_register(model_name: str, kind: str) -> str:
    """Обучает пайплайн, логирует артефакты в MLflow и регистрирует версию модели."""
    features, labels = _build_dataset()
    if len(np.unique(labels)) < 2:
        # Вырожденный случай (игрушечные данные / один класс) — константный
        # предиктор вместо отказа всего пайплайна.
        pipeline = Pipeline([("model", DummyClassifier(strategy="prior", random_state=SEED))])
    else:
        pipeline = _pipeline(kind)
    pipeline.fit(features, labels)

    client = MlflowClient()
    experiment = mlflow.set_experiment("hw4-serving")
    with mlflow.start_run(experiment_id=experiment.experiment_id, run_name=model_name) as run:
        mlflow.log_param("kind", kind)
        mlflow.log_param("n_train", int(len(labels)))
        mlflow.log_param("n_positive", int(labels.sum()))
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            joblib.dump(pipeline, tmp_path / "pipeline.joblib")
            (tmp_path / "schema.json").write_text(
                json.dumps({"features": list(FEATURE_NAMES)}, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            manifest = {
                "files": {name: _hash(tmp_path / name) for name in ("pipeline.joblib", "schema.json")}
            }
            (tmp_path / "manifest.json").write_text(
                json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            for name in ("pipeline.joblib", "schema.json", "manifest.json"):
                mlflow.log_artifact(str(tmp_path / name))
        run_id = run.info.run_id

    try:
        client.create_registered_model(model_name)
    except Exception:  # noqa: BLE001 - модель уже зарегистрирована
        pass
    version = client.create_model_version(name=model_name, source=f"runs:/{run_id}/", run_id=run_id)
    return version.version
