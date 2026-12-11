"""model-host: one listening port per model version found in models/.

Each version under models/<model_name>/<version>/ gets its own address
host:(base_port + k), k = order of first discovery. A control port serves the
component map (GET /components) for the gateway and the stream worker.
"""

from __future__ import annotations

import json
import logging
import math
import os
import threading
import time
from pathlib import Path
from typing import Any

from . import common as c
from .httpd import ApiError, Router, serve

log = logging.getLogger("hw6.modelhost")
HOST_NAME = c.env("HW6_COMPONENT_HOST", "model-host")
BASE_PORT = int(c.env("HW6_BASE_PORT", "8100"))
CONTROL_PORT = int(c.env("HW6_MODELHOST_CONTROL_PORT", "8099"))
# Local-stand only (HW6_TEST_HOOKS=1): emulate the server's per-port iptables block.
TEST_HOOKS = os.environ.get("HW6_TEST_HOOKS") == "1"
TEST_BLOCKS: dict[tuple[str, str], str] = {}


class Linear:
    def __init__(self, model_dir: Path):
        weights = json.loads((model_dir / "weights.json").read_text(encoding="utf-8"))
        self.bias = float(weights.get("bias", 0.0))
        self.coefficients = [float(x) for x in weights["coefficients"]]
        self.order = c.load_schema(model_dir) or []
        if len(self.order) != len(self.coefficients):
            raise ValueError("schema/coefficients length mismatch")

    def predict(self, features: list[float]) -> float:
        raw = self.bias + sum(w * x for w, x in zip(self.coefficients, features))
        return max(0.0, raw)


def load_model(model_dir: Path) -> Linear:
    if (model_dir / "weights.json").is_file():
        return Linear(model_dir)
    raise ValueError(f"no loadable artifact in {model_dir}")


class Component:
    def __init__(self, name: str, version: str, model_dir: Path, port: int):
        self.name, self.version, self.port = name, version, port
        self.model = load_model(model_dir)
        router = Router()
        router.add("POST", "/predict", self.predict)
        router.add("GET", "/health", lambda _r: {"status": "ok", "model_name": name, "model_version": version})
        self.server = serve(router, port)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def predict(self, request) -> dict[str, Any]:
        mode = TEST_BLOCKS.get((self.name, self.version))
        if mode == "drop":
            time.sleep(3600)
        if mode == "reject":
            raise ApiError("internal_error", "blocked (local test hook)", 503)
        body = request.json()
        if not isinstance(body, dict) or set(body) != {"features"} or not isinstance(body["features"], list):
            raise ApiError("invalid_request", "body must be {\"features\": [...]}")
        features = body["features"]
        if not all(c.is_number(x) and math.isfinite(x) for x in features):
            raise ApiError("invalid_request", "features must be finite numbers")
        if len(features) != len(self.model.order):
            raise ApiError("incompatible_model", f"expected {len(self.model.order)} features, got {len(features)}")
        return {"value": float(self.model.predict([float(x) for x in features]))}

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class Host:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.components: dict[tuple[str, str], Component] = {}
        self.ports: dict[tuple[str, str], int] = {}
        self.next_k = 0
        self.failed: dict[tuple[str, str], float] = {}

    def discover(self) -> list[tuple[str, str, Path]]:
        found = []
        root = c.MODELS_DIR
        if not root.is_dir():
            return found
        for name_dir in root.iterdir():
            if not name_dir.is_dir() or name_dir.name.startswith("."):
                continue
            for ver_dir in name_dir.iterdir():
                if not ver_dir.is_dir() or ver_dir.name.startswith("."):
                    continue
                if (ver_dir / "manifest.json").is_file() and (ver_dir / "schema.json").is_file():
                    found.append((name_dir.name, ver_dir.name, ver_dir))
        found.sort(key=lambda t: (t[0], int(t[1]) if t[1].isdigit() else 10**9, t[1]))
        return found

    def scan(self) -> None:
        found = self.discover()
        keys = {(n, v) for n, v, _ in found}
        with self.lock:
            for key in list(self.components):
                if key not in keys:
                    self.components.pop(key).stop()
            for name, version, path in found:
                key = (name, version)
                if key in self.components:
                    continue
                if key in self.failed and time.monotonic() - self.failed[key] < 5:
                    continue
                if key not in self.ports:
                    self.ports[key] = BASE_PORT + self.next_k
                    self.next_k += 1
                try:
                    self.components[key] = Component(name, version, path, self.ports[key])
                    self.failed.pop(key, None)
                    log.info("component %s/%s on port %s", name, version, self.ports[key])
                except Exception as error:  # noqa: BLE001
                    self.failed[key] = time.monotonic()
                    log.warning("cannot start %s/%s: %s", name, version, error)

    def table(self) -> dict[str, dict[str, str]]:
        with self.lock:
            out: dict[str, dict[str, str]] = {}
            for (name, version), comp in sorted(self.components.items()):
                out.setdefault(name, {})[version] = f"{HOST_NAME}:{comp.port}"
            return out


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    host = Host()
    host.scan()
    router = Router()
    router.add("GET", "/components", lambda _r: {"components": host.table()})
    router.add("GET", "/health", lambda _r: {"status": "ok"})
    if TEST_HOOKS:
        def block(request):
            body = request.json()
            key = (body["model_name"], body["model_version"])
            if body.get("mode"):
                TEST_BLOCKS[key] = body["mode"]
            else:
                TEST_BLOCKS.pop(key, None)
            return {"blocks": [list(k) + [v] for k, v in TEST_BLOCKS.items()]}
        router.add("POST", "/_test/block", block)
    control = serve(router, CONTROL_PORT)
    threading.Thread(target=control.serve_forever, daemon=True).start()
    while True:
        try:
            host.scan()
        except Exception as error:  # noqa: BLE001
            log.warning("scan failed: %s", error)
        time.sleep(float(os.environ.get("HW6_SCAN_INTERVAL", "1")))


if __name__ == "__main__":
    main()
