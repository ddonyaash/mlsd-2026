"""monitor: Prometheus /metrics and periodic stream_lag evaluation."""

from __future__ import annotations

import logging
import threading
import time

from . import common as c
from . import domain as d
from . import state as s
from .httpd import Response, Router, serve

log = logging.getLogger("hw6.monitor")
PORT = int(c.env("HW6_MONITOR_PORT", "8084"))


def lag_loop() -> None:
    while True:
        time.sleep(2)
        try:
            health = d.stream_health()
            if health["oldest_pending_idle_seconds"] >= d.LAG_SECONDS:
                with s.tx() as conn:
                    d.evaluate_stream_lag(conn, health)
        except Exception as error:  # noqa: BLE001
            log.warning("lag check failed: %s", error)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    router = Router()
    router.add("GET", "/metrics", lambda _r: Response(200, d.metrics_text(), "text/plain; version=0.0.4"))
    router.add("GET", "/health", lambda _r: {"status": "ok"})
    threading.Thread(target=lag_loop, daemon=True).start()
    serve(router, PORT).serve_forever()


if __name__ == "__main__":
    main()
