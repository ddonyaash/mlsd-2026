"""Tiny JSON HTTP server on the standard library."""

from __future__ import annotations

import json
import logging
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable
from urllib.parse import parse_qs, urlsplit

log = logging.getLogger("hw6.httpd")

ERROR_STATUS = {
    "invalid_request": 400,
    "forecast_not_found": 404,
    "model_not_found": 404,
    "alert_not_found": 404,
    "not_found": 404,
    "conflict": 409,
    "incompatible_model": 409,
    "candidate_not_admitted": 409,
    "no_previous_version": 409,
    "model_unavailable": 503,
    "internal_error": 500,
}


class ApiError(Exception):
    def __init__(self, code: str, message: str = "", status: int | None = None):
        super().__init__(message or code)
        self.code = code
        self.message = message or code
        self.status = status or ERROR_STATUS.get(code, 400)


class Response:
    def __init__(self, status: int, body: Any, content_type: str = "application/json"):
        self.status = status
        self.body = body
        self.content_type = content_type


Handler = Callable[["Request"], Any]


class Request:
    def __init__(self, method: str, path: str, query: dict[str, list[str]], raw: bytes, headers: Any):
        self.method = method
        self.path = path
        self.query = query
        self.raw = raw
        self.headers = headers
        self.params: dict[str, str] = {}

    def json(self, allow_empty: bool = False) -> Any:
        if not self.raw.strip():
            if allow_empty:
                return {}
            raise ApiError("invalid_request", "empty body")
        try:
            return json.loads(self.raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            raise ApiError("invalid_request", "body is not JSON") from None


class Router:
    def __init__(self) -> None:
        self.routes: list[tuple[str, list[str], Handler]] = []

    def add(self, method: str, pattern: str, handler: Handler) -> None:
        self.routes.append((method, pattern.strip("/").split("/"), handler))

    def match(self, method: str, path: str) -> tuple[Handler | None, dict[str, str], bool]:
        parts = path.strip("/").split("/")
        path_seen = False
        for route_method, pattern, handler in self.routes:
            if len(pattern) != len(parts):
                continue
            params: dict[str, str] = {}
            ok = True
            for want, got in zip(pattern, parts):
                if want.startswith("{") and want.endswith("}"):
                    if not got:
                        ok = False
                        break
                    params[want[1:-1]] = got
                elif want != got:
                    ok = False
                    break
            if not ok:
                continue
            path_seen = True
            if route_method == method:
                return handler, params, True
        return None, {}, path_seen


def serve(router: Router, port: int, host: str = "0.0.0.0") -> ThreadingHTTPServer:
    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:  # quiet
            return

        def _handle(self, method: str) -> None:
            split = urlsplit(self.path)
            from urllib.parse import unquote

            path = unquote(split.path)
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            request = Request(method, path, parse_qs(split.query, keep_blank_values=True), raw, self.headers)
            handler, params, seen = router.match(method, path)
            try:
                if handler is None:
                    if seen:
                        raise ApiError("invalid_request", "method not allowed", 405)
                    raise ApiError("not_found", "no such endpoint", 404)
                request.params = params
                result = handler(request)
                response = result if isinstance(result, Response) else Response(200, result)
            except ApiError as error:
                response = Response(error.status, {"error": {"code": error.code, "message": error.message}})
            except Exception as error:  # noqa: BLE001
                log.error("unhandled %s %s: %s", method, path, traceback.format_exc())
                response = Response(500, {"error": {"code": "internal_error", "message": str(error)[:200]}})
            if response.content_type == "application/json":
                payload = json.dumps(response.body).encode()
            else:
                payload = str(response.body).encode()
            self.send_response(response.status)
            self.send_header("Content-Type", response.content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:  # noqa: N802
            self._handle("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._handle("POST")

    server = ThreadingHTTPServer((host, port), _Handler)
    server.daemon_threads = True
    return server
