"""stream-worker, 8083: поток транзакций и заданий (TECHNICAL.md §§4–10).

Логика — в hw5.worker; здесь только запуск: HTTP-ручки в отдельном потоке,
обработка Redis Streams — в главном (пауза останавливает её целиком, §8).
"""
from __future__ import annotations

import logging
import sys
import threading

sys.path.insert(0, "/opt/hw5/src")

from hw5.httpd import serve  # noqa: E402
from hw5.worker import Worker, make_routes  # noqa: E402


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    worker = Worker()
    threading.Thread(target=serve, args=(make_routes(worker), 8083), daemon=True).start()
    worker.startup()
    worker.run()


if __name__ == "__main__":
    main()
