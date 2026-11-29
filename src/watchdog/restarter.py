"""Hilo que ejecuta los reinicios, para no bloquear el event loop de Bully."""
import logging
import queue
import threading

logger = logging.getLogger("restarter")


class Restarter:
    def __init__(self, docker_client, stop_timeout):
        self._docker = docker_client
        self._stop_timeout = stop_timeout
        self._queue = queue.Queue()
        self._pending = set()
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._run, name="restarter", daemon=True)

    def start(self):
        self._thread.start()

    def enqueue(self, name):
        with self._lock:
            if name in self._pending:
                return
            self._pending.add(name)
        self._queue.put(name)

    def _run(self):
        while True:
            name = self._queue.get()
            logger.info("[DOCKER] reiniciando contenedor %s ...", name)
            ok, detail = self._docker.restart(name, self._stop_timeout)
            if ok:
                logger.info("[DOCKER] %s reiniciado correctamente (%s)", name, detail)
            else:
                logger.error(
                    "[DOCKER] FALLÓ el reinicio de %s: %s (se reintentará tras el cooldown)",
                    name, detail,
                )
            with self._lock:
                self._pending.discard(name)
