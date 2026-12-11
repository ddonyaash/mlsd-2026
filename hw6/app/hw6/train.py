"""Training pipeline — the `train_entrypoint` of manifest.json.

    python -m hw6.train

Inputs (env): HW6_INPUT_DIR (request.json, slices.json, train/events.jsonl),
HW6_MODEL_OUT (published versions, default /models), HW6_WORK_DIR (clean
staging dir on the same volume). The pipeline writes exactly one directory
<HW6_WORK_DIR>/<model_name>/<version>/ with weights.json, schema.json and
manifest.json. When run directly (HW6_PUBLISH unset or "1") it then performs
the system step itself: hash check, MLflow run, atomic rename into
HW6_MODEL_OUT. The trainer service runs it with HW6_PUBLISH=0 and publishes.

Model: linear regression without intercept on the course feature schema,
fitted on full weeks whose 52-week lag lies inside the corpus. Weeks missing
from the corpus (no events in any zone, e.g. removed validation weeks) are not
used as targets; their values are linearly interpolated for lag features.
"""

from __future__ import annotations

import gzip
import json
import os
import sys
import uuid
from datetime import date, timedelta
from pathlib import Path

MODEL_NAME = "demand-ridge"
FEATURE_ORDER = ["lag_1", "lag_2", "lag_4", "lag_8", "lag_52", "ma_4", "ma_8", "ma_52",
                 "week_sin", "week_cos", "trend"]
ACTIVE = ["lag_1", "lag_52", "ma_4"]
FALLBACK = ["lag_1", "ma_4"]
WEEK = timedelta(days=7)


def sha256(path: Path) -> str:
    import hashlib

    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_events(input_dir: Path):
    for name in ("train/events.jsonl", "train/events.jsonl.gz"):
        path = input_dir / name
        if path.is_file():
            opener = gzip.open if name.endswith(".gz") else open
            with opener(path, "rt", encoding="utf-8") as handle:
                for line in handle:
                    line = line.strip()
                    if line:
                        yield json.loads(line)
            return
    raise FileNotFoundError("train/events.jsonl not found in " + str(input_dir))


def weekly_table(input_dir: Path, start: date) -> tuple[list[list[float]], int, list[str]]:
    doc = json.loads((input_dir / "slices.json").read_text(encoding="utf-8"))
    table = doc["slices"] if isinstance(doc, dict) and "slices" in doc else doc
    names = list(table)
    zone_to_slice = {int(z): i for i, name in enumerate(names) for z in table[name]}
    sums: dict[tuple[int, int], float] = {}
    last_day = None
    seen: set[tuple[int, str]] = set()
    for event in read_events(input_dir):
        try:
            zone, day, count = int(event["zone_id"]), date.fromisoformat(event["date"]), int(event["trip_count"])
        except (KeyError, TypeError, ValueError):
            continue
        if zone not in zone_to_slice or day < start or count < 0:
            continue
        key = (zone, event["date"])
        if key in seen:  # one daily record per (zone, date)
            continue
        seen.add(key)
        index = (day - start).days // 7
        sums[(zone_to_slice[zone], index)] = sums.get((zone_to_slice[zone], index), 0.0) + count
        last_day = day if last_day is None or day > last_day else last_day
    if last_day is None:
        raise ValueError("empty training corpus")
    weeks = (last_day - start).days // 7 + 1
    matrix = [[sums.get((i, t), 0.0) for t in range(weeks)] for i in range(len(names))]
    return matrix, weeks, names


def impute(matrix: list[list[float]], weeks: int) -> tuple[list[list[float]], set[int]]:
    gaps = {t for t in range(weeks) if sum(row[t] for row in matrix) == 0}
    filled = [row[:] for row in matrix]
    for t in sorted(gaps):
        lo = t - 1
        while lo in gaps:
            lo -= 1
        hi = t + 1
        while hi in gaps:
            hi += 1
        for row in filled:
            if lo < 0 and hi >= weeks:
                row[t] = 0.0
            elif lo < 0:
                row[t] = row[hi]
            elif hi >= weeks:
                row[t] = row[lo]
            else:
                row[t] = row[lo] + (row[hi] - row[lo]) * (t - lo) / (hi - lo)
    return filled, gaps


def features(row: list[float], t: int, names: list[str]) -> list[float]:
    def at(k: int) -> float:
        j = t - k
        return row[j] if j >= 0 else 0.0

    out = []
    for name in names:
        if name.startswith("lag_"):
            out.append(at(int(name[4:])))
        elif name.startswith("ma_"):
            k = int(name[3:])
            out.append(sum(at(j) for j in range(1, k + 1)) / k)
        else:
            raise KeyError(name)
    return out


def solve(a: list[list[float]], b: list[float]) -> list[float]:
    n = len(b)
    m = [row[:] + [b[i]] for i, row in enumerate(a)]
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(m[r][col]))
        if abs(m[pivot][col]) < 1e-12:
            raise ValueError("singular system")
        m[col], m[pivot] = m[pivot], m[col]
        for r in range(n):
            if r != col:
                factor = m[r][col] / m[col][col]
                for k in range(col, n + 1):
                    m[r][k] -= factor * m[col][k]
    return [m[i][n] / m[i][i] for i in range(n)]


def fit(matrix: list[list[float]], weeks: int) -> dict:
    filled, gaps = impute(matrix, weeks)
    active = ACTIVE if weeks > 52 else FALLBACK
    first = 52 if weeks > 52 else 4
    targets = [t for t in range(first, weeks) if t not in gaps]
    if not targets:
        raise ValueError("not enough weeks to train")
    rows, ys = [], []
    for t in targets:
        for i, row in enumerate(filled):
            rows.append(features(row, t, active))
            ys.append(matrix[i][t])
    k = len(active)
    xtx = [[sum(r[p] * r[q] for r in rows) for q in range(k)] for p in range(k)]
    scale = sum(xtx[p][p] for p in range(k)) / k or 1.0
    for p in range(k):
        xtx[p][p] += 1e-9 * scale  # numerical safety only
    xty = [sum(r[p] * y for r, y in zip(rows, ys)) for p in range(k)]
    beta = solve(xtx, xty)
    preds = [max(0.0, sum(b * x for b, x in zip(beta, r))) for r in rows]
    mae = sum(abs(p - y) for p, y in zip(preds, ys)) / len(ys)
    coefficients = [0.0] * len(FEATURE_ORDER)
    for name, value in zip(active, beta):
        coefficients[FEATURE_ORDER.index(name)] = value
    return {"coefficients": coefficients, "mae_train": mae, "first": targets[0], "last": targets[-1],
            "rows": len(ys), "gaps": sorted(gaps), "active": active}


def next_version(model_out: Path, name: str) -> str:
    base = model_out / name
    used = [int(p.name) for p in base.iterdir() if p.is_dir() and p.name.isdigit()] if base.is_dir() else []
    return str(max(used) + 1 if used else 1)


def run() -> dict:
    input_dir = Path(os.environ.get("HW6_INPUT_DIR") or "/input")
    model_out = Path(os.environ.get("HW6_MODEL_OUT") or "/models")
    work_dir = Path(os.environ.get("HW6_WORK_DIR") or (model_out / ".work" / uuid.uuid4().hex))
    work_dir.mkdir(parents=True, exist_ok=True)
    request = json.loads((input_dir / "request.json").read_text(encoding="utf-8"))
    start = date.fromisoformat(request.get("train_from") or request["observed_from"])
    start -= timedelta(days=start.weekday())
    matrix, weeks, _names = weekly_table(input_dir, start)
    model = fit(matrix, weeks)
    version = next_version(model_out, MODEL_NAME)
    target = work_dir / MODEL_NAME / version
    target.mkdir(parents=True, exist_ok=False)
    (target / "weights.json").write_text(
        json.dumps({"bias": 0.0, "coefficients": model["coefficients"]}, indent=1), encoding="utf-8")
    (target / "schema.json").write_text(json.dumps({"feature_order": FEATURE_ORDER}, indent=1), encoding="utf-8")
    files = {name: {"sha256": sha256(target / name), "bytes": (target / name).stat().st_size}
             for name in ("weights.json", "schema.json")}
    manifest = {
        "model_name": MODEL_NAME,
        "model_version": version,
        "files": files,
        "model_type": "linear",
        "fit": {"method": "least-squares-without-intercept", "active_features": model["active"],
                "rows": model["rows"], "gap_weeks": len(model["gaps"])},
        "window_from": (start + WEEK * model["first"]).isoformat(),
        "window_until": (start + WEEK * (model["last"] + 1)).isoformat(),
        "mae_train": model["mae_train"],
    }
    (target / "manifest.json").write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    result = {"model_name": MODEL_NAME, "model_version": version, "stage": str(target),
              "mae_train": model["mae_train"]}
    if os.environ.get("HW6_PUBLISH", "1") != "0":
        from .publish import publish

        published = publish(work_dir, model_out, os.environ.get("HW6_TRIGGER") or "manual")
        result.update(published)
    return result


def main() -> int:
    try:
        result = run()
    except Exception as error:  # noqa: BLE001
        print(json.dumps({"error": f"{type(error).__name__}: {error}"}), file=sys.stderr)
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
