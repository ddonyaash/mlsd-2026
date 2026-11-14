"""Минимальный JSON HTTP-сервер на stdlib — без сторонних веб-зависимостей."""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str):
        self.status = status
        self.code = code
        self.message = message
        super().__init__(f"{status} {code}: {message}")


def error_body(code: str, message: str) -> dict:
    return {"error": {"code": code, "message": message}}


def make_handler(routes: dict):
    """routes: {(method, path): callable(query: dict, body) -> (status, dict)}"""

    class Handler(BaseHTTPRequestHandler):
        server_version = "hw4-service/1.0"

        def _dispatch(self, method: str) -> None:
            parsed = urlparse(self.path)
            query = {key: value[0] for key, value in parse_qs(parsed.query).items()}
            body = None
            length = int(self.headers.get("Content-Length") or 0)
            if length:
                raw = self.rfile.read(length)
                try:
                    body = json.loads(raw.decode("utf-8"))
                except ValueError:
                    self._write(400, error_body("invalid_request", "тело запроса не JSON"))
                    return
            handler = routes.get((method, parsed.path))
            if handler is None:
                self._write(404, error_body("not_found", "нет такого маршрута"))
                return
            try:
                status, payload = handler(query, body)
            except ApiError as error:
                self._write(error.status, error_body(error.code, error.message))
                return
            except Exception as error:  # noqa: BLE001 - не роняем сервис на отказе обработчика
                self._write(500, error_body("internal_error", str(error)))
                return
            self._write(status, payload)

        def _write(self, status: int, payload: dict) -> None:
            data = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):  # noqa: N802
            self._dispatch("GET")

        def do_POST(self):  # noqa: N802
            self._dispatch("POST")

        def log_message(self, format, *args):  # noqa: A002
            pass

    return Handler


def serve(routes: dict, port: int) -> None:
    server = ThreadingHTTPServer(("0.0.0.0", port), make_handler(routes))
    server.serve_forever()
