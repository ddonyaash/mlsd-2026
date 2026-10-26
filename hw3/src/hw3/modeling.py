"""Модели HW3: конфигурации кандидатов, Pipeline, метрики, правило выбора, комплект.

Чистая логика без S3 и MLflow: проверяется независимо от среды.
"""
from __future__ import annotations

import hashlib
import importlib
import importlib.metadata
import json
import math
import re
from pathlib import Path

import numpy as np

SEED = 2026
CLIP = 1e-12
TIE = 1e-12
FEATURES = (
    ("order_count", "int64"),
    ("total_amount", "decimal(20,6)"),
    ("average_order_amount", "decimal(20,2)"),
)
FAMILY_RANK = {"constant": 0, "logistic": 1, "tree": 2}
SELECTION_RULE = "validation_log_loss_v1"
SCHEMA_VERSION = "hw3-features-v1"
ALLOWED_PREPROCESSING = {
    "sklearn.preprocessing.StandardScaler",
    "sklearn.preprocessing.MinMaxScaler",
    "sklearn.preprocessing.MaxAbsScaler",
    "sklearn.preprocessing.RobustScaler",
    "sklearn.preprocessing.FunctionTransformer",
}
TREE_DEPTHS = {2, 3, 4, 5}
TREE_LEAVES = {20, 50, 100}
_ID = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_STEP_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,31}")


def dumps(value) -> str:
    """JSON артефактов: UTF-8, ключи без повторов, только конечные числа."""
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, indent=2) + "\n"


# --- конфигурации --------------------------------------------------------------------

def _fail(message: str):
    raise ValueError("config/candidates.json: " + message)


def load_candidates(path: str | Path) -> list[dict]:
    """Читает и проверяет объявленные конфигурации (раздел 4 контракта и ограничения HW3.md)."""
    try:
        candidates = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        _fail(f"не читается: {error}")
    if not isinstance(candidates, list) or not candidates:
        _fail("ожидается непустой JSON-массив")
    seen = set()
    for item in candidates:
        if not isinstance(item, dict) or set(item) != {
            "experiment_id", "family", "preprocessing", "estimator_params",
        }:
            _fail("у кандидата ровно поля experiment_id, family, preprocessing, estimator_params")
        eid, family = item["experiment_id"], item["family"]
        if not isinstance(eid, str) or not _ID.fullmatch(eid):
            _fail(f"experiment_id {eid!r}: ASCII [A-Za-z0-9_.-], до 64 символов")
        if eid in seen:
            _fail(f"experiment_id {eid!r} повторяется")
        seen.add(eid)
        if family not in FAMILY_RANK:
            _fail(f"{eid}: family должно быть constant, logistic или tree")
        _check_preprocessing(eid, item["preprocessing"])
        _check_estimator(eid, family, item["estimator_params"], item["preprocessing"])
    families = [item["family"] for item in candidates]
    if families.count("constant") != 1 or "logistic" not in families or "tree" not in families:
        _fail("нужны ровно одна константа и минимум по одному logistic и tree")
    constant = next(item for item in candidates if item["family"] == "constant")
    if constant["experiment_id"] != "constant":
        _fail('у константы experiment_id должен быть "constant"')
    return candidates


def _check_preprocessing(eid: str, steps) -> None:
    if not isinstance(steps, list):
        _fail(f"{eid}: preprocessing — список")
    names = set()
    for step in steps:
        if not isinstance(step, dict) or set(step) != {"name", "class", "params"}:
            _fail(f"{eid}: шаг preprocessing — поля name, class, params")
        if not isinstance(step["name"], str) or not _STEP_NAME.fullmatch(step["name"]) or step["name"] == "model":
            _fail(f"{eid}: недопустимое имя шага {step['name']!r}")
        if step["name"] in names:
            _fail(f"{eid}: имя шага {step['name']!r} повторяется")
        names.add(step["name"])
        if step["class"] not in ALLOWED_PREPROCESSING:
            _fail(f"{eid}: класс {step['class']!r} не разрешён")
        if not isinstance(step["params"], dict):
            _fail(f"{eid}: params шага — объект")
        if step["class"].endswith("FunctionTransformer"):
            if set(step["params"]) - {"func"} or step["params"].get("func") not in (None, "numpy.log1p"):
                _fail(f"{eid}: FunctionTransformer допускает только func = null или \"numpy.log1p\"")


def _check_estimator(eid: str, family: str, params, preprocessing) -> None:
    if not isinstance(params, dict):
        _fail(f"{eid}: estimator_params — объект")
    if family == "constant":
        if params or preprocessing:
            _fail("constant: preprocessing=[] и estimator_params={}")
        return
    if params.get("random_state", SEED) != SEED:
        _fail(f"{eid}: random_state должен быть {SEED} или отсутствовать")
    if params.get("class_weight") is not None:
        _fail(f"{eid}: class_weight должен быть None (веса классов не меняются)")
    if family == "tree":
        if params.get("max_depth") not in TREE_DEPTHS:
            _fail(f"{eid}: max_depth — одно из {sorted(TREE_DEPTHS)}")
        if params.get("min_samples_leaf") not in TREE_LEAVES or isinstance(params.get("min_samples_leaf"), bool):
            _fail(f"{eid}: min_samples_leaf — одно из {sorted(TREE_LEAVES)}")
        if params.get("criterion", "gini") != "gini" or params.get("splitter", "best") != "best":
            _fail(f"{eid}: criterion=gini и splitter=best зафиксированы")


# --- Pipeline ------------------------------------------------------------------------

def build_pipeline(candidate: dict):
    """Собирает необученный Pipeline из конфигурации: без чтения данных, сети и обучения."""
    from sklearn.dummy import DummyClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline
    from sklearn.tree import DecisionTreeClassifier

    steps = []
    for step in candidate["preprocessing"]:
        module, _, name = step["class"].rpartition(".")
        params = dict(step["params"])
        if name == "FunctionTransformer":
            params["func"] = np.log1p if params.get("func") == "numpy.log1p" else None
        steps.append((step["name"], getattr(importlib.import_module(module), name)(**params)))
    family, params = candidate["family"], dict(candidate["estimator_params"])
    if family == "constant":
        # random_state есть у DummyClassifier, значит, по контракту он равен 2026 и виден в resolved_params.
        estimator = DummyClassifier(strategy="prior", random_state=SEED)
    elif family == "logistic":
        estimator = LogisticRegression(**{**params, "random_state": SEED})
    else:
        estimator = DecisionTreeClassifier(**{**params, "random_state": SEED})
    steps.append(("model", estimator))
    pipeline = Pipeline(steps)
    # Для всех компонентов, поддерживающих random_state, он фактически равен 2026 (раздел 4 контракта).
    for _, step in pipeline.steps:
        if "random_state" in step.get_params(deep=False):
            step.set_params(random_state=SEED)
    return pipeline


def _jsonable(value):
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, np.generic):
        return _jsonable(value.item())
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("нефинитный параметр модели")
        return value
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if value is np.log1p:
        return "numpy.log1p"
    raise ValueError(f"параметр {value!r} не сериализуется")


def resolved_params(pipeline) -> dict:
    """Фактические параметры всех шагов Pipeline, включая значения по умолчанию библиотеки."""
    return {
        "pipeline": [
            {
                "name": name,
                "class": type(step).__module__ + "." + type(step).__name__,
                "params": _jsonable(step.get_params(deep=False)),
            }
            for name, step in pipeline.steps
        ]
    }


# --- метрики -------------------------------------------------------------------------

def binary_log_loss(y, p) -> float:
    """Средний бинарный log loss, натуральный логарифм, clipping [1e-12, 1-1e-12]."""
    y = np.asarray(y, dtype="float64")
    clipped = np.clip(np.asarray(p, dtype="float64"), CLIP, 1.0 - CLIP)
    return float(-np.mean(y * np.log(clipped) + (1.0 - y) * np.log(1.0 - clipped)))


def group_metrics(y, p) -> dict:
    """n, n_positive, log_loss, roc_auc и причины отсутствия (раздел 6 контракта)."""
    from sklearn.metrics import roc_auc_score

    y = np.asarray(y)
    n, positives = int(len(y)), int(np.sum(y))
    if n == 0:
        return dict(n=0, n_positive=0, log_loss=None, roc_auc=None,
                    log_loss_reason="empty_group", roc_auc_reason="empty_group")
    result = dict(n=n, n_positive=positives, log_loss=binary_log_loss(y, p), log_loss_reason=None)
    if positives in (0, n):
        return {**result, "roc_auc": None, "roc_auc_reason": "single_class"}
    # Равные значения вносят половинный вклад (sklearn считает ROC по порогам).
    return {**result, "roc_auc": float(roc_auc_score(y, p)), "roc_auc_reason": None}


def select_experiment(results: list[dict]) -> dict:
    """Минимальный validation log loss; в пределах 1e-12 — константа, логистика, дерево,
    внутри семейства меньший experiment_id."""
    best = min(item["validation_log_loss"] for item in results)
    tied = [item for item in results if item["validation_log_loss"] - best <= TIE]
    return min(tied, key=lambda item: (FAMILY_RANK[item["family"]], item["experiment_id"]))


# --- комплект ------------------------------------------------------------------------

def freeze_requirements() -> str:
    """Точный список установленных пакетов: окружение, в котором обучена модель."""
    seen = {}
    for dist in importlib.metadata.distributions():
        name = dist.metadata["Name"]
        if name:
            seen[re.sub(r"[-_.]+", "-", name).lower()] = f"{name}=={dist.version}"
    return "\n".join(seen[key] for key in sorted(seen)) + "\n"


def schema_document() -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "features": [{"name": n, "source_type": t, "model_type": "float64"} for n, t in FEATURES],
        "positive_class": 1,
    }


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def model_id_of(files: list[dict]) -> str:
    """SHA-256 канонического JSON списка файлов (раздел 7 контракта)."""
    body = json.dumps(sorted(files, key=lambda f: f["path"]), sort_keys=True,
                      separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


def write_bundle(pipeline, family: str, directory: Path, lock_text: str | None = None) -> dict:
    """pipeline.joblib, schema.json, requirements.lock и manifest.json; возвращает манифест."""
    import joblib

    directory.mkdir(parents=True, exist_ok=True)
    joblib.dump(pipeline, directory / "pipeline.joblib")
    (directory / "schema.json").write_text(dumps(schema_document()), encoding="utf-8")
    (directory / "requirements.lock").write_text(
        lock_text if lock_text is not None else freeze_requirements(), encoding="utf-8")
    files = [{"path": name, "sha256": _sha256(directory / name)}
             for name in ("pipeline.joblib", "requirements.lock", "schema.json")]
    manifest = {"contract_version": "hw3-temporal-v1", "model_id": model_id_of(files),
                "family": family, "files": files}
    (directory / "manifest.json").write_text(dumps(manifest), encoding="utf-8")
    return manifest


LOCKED_PACKAGES = ("scikit-learn", "numpy", "pandas", "scipy", "pyarrow", "joblib", "mlflow", "boto3")


def checked_lock(text: str) -> str:
    """requirements.lock из Git должен описывать именно то окружение, в котором идёт обучение."""
    def norm(name: str) -> str:
        return re.sub(r"[-_.]+", "-", name).lower()

    def pins(body: str) -> dict:
        return {norm(line.split("==")[0]): line.split("==")[1].strip()
                for line in body.splitlines() if "==" in line and not line.startswith("#")}

    locked, actual = pins(text), pins(freeze_requirements())
    for name in LOCKED_PACKAGES:
        if locked.get(name) != actual.get(name):
            raise RuntimeError(
                f"hw3/requirements.lock не соответствует окружению: {name} "
                f"в lock {locked.get(name)}, установлен {actual.get(name)}"
            )
    return text
