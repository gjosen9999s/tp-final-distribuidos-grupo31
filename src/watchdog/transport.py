"""Transporte del watchdog sobre RabbitMQ

- Un hilo consumidor, con su propia conexión, vuelca todo lo recibido en inbox.
- Los publishers (uno por destino) se usan solo desde el hilo del event loop.

La cola de cada watchdog es exclusiva y se destruye al desconectarse
"""
import logging
import queue
import threading
import time

from common.health import protocol
from common.middleware.middleware_rabbitmq import MessageMiddlewareExchangeRabbitMQ

logger = logging.getLogger("transport")


class Transport:
    def __init__(self, cfg, inbox):
        self.cfg = cfg
        self.inbox = inbox
        self._consumer = None
        self._thread = None
        self._stop = threading.Event()
        self._pub_all = None
        self._pub_peer = {}

    def start(self):
        self._pub_all = self._connect_retry([protocol.KEY_ALL])
        for peer in self.cfg.peer_ids:
            self._pub_peer[peer] = self._connect_retry([protocol.key_for(peer)])

        self._thread = threading.Thread(target=self._consume_loop, name="wd-consumer", daemon=True)
        self._thread.start()
        if not self._wait_bound():
            logger.warning("[TRANSPORT] el consumidor tardó demasiado en quedar suscripto")
        logger.info(
            "[TRANSPORT] suscripto a %s",
            [protocol.KEY_HEALTH, protocol.key_for(self.cfg.wd_id), protocol.KEY_ALL],
        )

    def stop(self):
        self._stop.set()
        consumer = self._consumer
        if consumer is not None:
            try:
                consumer.stop_consuming_threadsafe()
            except Exception:
                pass
        for pub in [self._pub_all, *self._pub_peer.values()]:
            try:
                if pub is not None:
                    pub.close()
            except Exception:
                pass

    def send_to(self, peer_id, msg):
        self._send(self._pub_peer.get(peer_id), msg, f"watchdog {peer_id}")

    def broadcast(self, msg):
        self._send(self._pub_all, msg, "todos")

    def _send(self, publisher, msg, target):
        if publisher is None:
            return
        try:
            publisher.send(protocol.encode(msg))
        except Exception as exc:
            logger.warning("[TRANSPORT] no se pudo enviar %s a %s: %s", msg.get("t"), target, exc)

    def _connect_retry(self, routing_keys):
        while not self._stop.is_set():
            try:
                return MessageMiddlewareExchangeRabbitMQ(
                    self.cfg.mom_host, protocol.EXCHANGE, routing_keys
                )
            except Exception as exc:
                logger.warning("[TRANSPORT] RabbitMQ no disponible (%s); reintento en 1s", exc)
                time.sleep(1)
        return None

    def _consume_loop(self):
        keys = [protocol.KEY_HEALTH, protocol.key_for(self.cfg.wd_id), protocol.KEY_ALL]

        def on_message(body, ack, nack):
            try:
                self.inbox.put(protocol.decode(body))
            except Exception as exc:
                logger.warning("[TRANSPORT] mensaje inválido descartado: %s", exc)
            finally:
                ack()

        while not self._stop.is_set():
            try:
                self._consumer = MessageMiddlewareExchangeRabbitMQ(
                    self.cfg.mom_host, protocol.EXCHANGE, keys
                )
                self._consumer.start_consuming(on_message)
            except Exception as exc:
                if self._stop.is_set():
                    break
                logger.error("[TRANSPORT] consumidor caído (%s); reconectando en 1s", exc)
                self._consumer = None
                time.sleep(1)

    def _wait_bound(self, timeout=15.0):
        """Espera a que la cola exclusiva esté declarada.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            consumer = self._consumer
            if consumer is not None and consumer.queue_name:
                time.sleep(0.5)
                return True
            time.sleep(0.1)
        return False
