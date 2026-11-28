"""Emisor de heartbeats: avisa periodicamente que el nodo esta vivo.

Corre en un thread su propia conexión a RabbitMQ

Si el proceso muere, el hilo muere con él y los heartbeats dejan de llegar
"""
import logging
import os
import threading

from common.health import protocol
from common.middleware.middleware_rabbitmq import MessageMiddlewareExchangeRabbitMQ

logger = logging.getLogger("heartbeat")

DEFAULT_INTERVAL = 2.0


class HeartbeatSender:
    def __init__(self, node_name, mom_host, interval=DEFAULT_INTERVAL):
        self.node_name = node_name
        self.mom_host = mom_host
        self.interval = interval
        self._stop = threading.Event()
        self._thread = None

    @classmethod
    def from_env(cls):
        """Crea el emisor desde NODE_NAME, MOM_HOST y HEARTBEAT_INTERVAL.
        """
        node_name = os.getenv("NODE_NAME")
        if not node_name:
            logger.warning(
                "[HEARTBEAT] NODE_NAME no definido: este nodo NO emitirá heartbeats "
                "y el watchdog no podrá monitorearlo"
            )
            return None
        return cls(
            node_name,
            os.getenv("MOM_HOST", "localhost"),
            float(os.getenv("HEARTBEAT_INTERVAL", DEFAULT_INTERVAL)),
        )

    def start(self):
        self._thread = threading.Thread(
            target=self._run, name="heartbeat-sender", daemon=True
        )
        self._thread.start()
        logger.info(
            "[HEARTBEAT] emisor iniciado: nodo=%s intervalo=%.1fs",
            self.node_name, self.interval,
        )

    def stop(self):
        self._stop.set()

    def _run(self):
        mw = None
        message = protocol.encode({"t": protocol.HEARTBEAT, "name": self.node_name})
        while not self._stop.is_set():
            try:
                if mw is None:
                    mw = MessageMiddlewareExchangeRabbitMQ(
                        self.mom_host, protocol.EXCHANGE, [protocol.KEY_HEALTH]
                    )
                mw.send(message)
            except Exception as exc:
                logger.warning("[HEARTBEAT] no se pudo enviar (%s); reintento", exc)
                self._close(mw)
                mw = None
            self._stop.wait(self.interval)
        self._close(mw)

    @staticmethod
    def _close(mw):
        if mw is None:
            return
        try:
            mw.close()
        except Exception:
            pass
