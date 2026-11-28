"""Watchdog: heartbeats, Bully y reinicio de nodos caídos.

Un event loop procesa mensajes y timers
Tareas:
  - consumidor RabbitMQ (solo hace inbox.put)
  - emisor de heartbeat propio (conexión propia)
  - restarter (llamadas HTTP a Docker)

Solo el LIDER detecta caidas y ordena reinicios. Todos acumulan heartbeats.
"""
import logging
import queue
import threading
import time

from common.health import protocol
from common.health.heartbeat_sender import HeartbeatSender
from watchdog.bully import Bully, Phase, Role
from watchdog.docker_client import DockerClient
from watchdog.monitor import NodeMonitor
from watchdog.restarter import Restarter
from watchdog.transport import Transport

logger = logging.getLogger("watchdog")


class Watchdog:
    def __init__(self, cfg, docker_client=None):
        self.cfg = cfg
        self._stop = threading.Event()
        self._inbox = queue.Queue()

        self.transport = Transport(cfg, self._inbox)
        self.monitor = NodeMonitor(cfg.node_timeout, cfg.restart_cooldown)
        self.restarter = Restarter(docker_client or DockerClient(cfg.docker_socket), cfg.stop_timeout)
        self.heartbeat = HeartbeatSender(cfg.my_name, cfg.mom_host, cfg.heartbeat_interval)
        self.bully = Bully(
            my_id=cfg.wd_id,
            peer_ids=cfg.peer_ids,
            send_to=self.transport.send_to,
            broadcast=self.transport.broadcast,
            on_leader_change=self._on_leader_change,
            answer_timeout=cfg.answer_timeout,
            coordinator_timeout=cfg.coordinator_timeout,
        )

    def stop(self):
        self._stop.set()
        self._inbox.put(None)

    def run(self):
        cfg = self.cfg
        now = time.monotonic()

        watched = list(cfg.monitored) + [cfg.wd_name(p) for p in cfg.peer_ids]
        self.monitor.seed(watched, now, cfg.startup_grace)

        logger.info(
            "[START] %s id=%d/%d | vigila %d nodos + %d watchdogs | heartbeat=%.1fs timeout=%.1fs "
            "cooldown=%.1fs gracia=%.1fs",
            cfg.my_name, cfg.wd_id, cfg.wd_count, len(cfg.monitored), len(cfg.peer_ids),
            cfg.heartbeat_interval, cfg.node_timeout, cfg.restart_cooldown, cfg.startup_grace,
        )

        self.restarter.start()
        self.transport.start()
        self.heartbeat.start()

        now = time.monotonic()
        election_at = now + cfg.startup_delay
        election_started = False
        next_check = now + cfg.check_interval
        next_status = now + cfg.status_interval
        logger.info("[START] primera elección en %.1fs (para dejar conectarse a los demás)", cfg.startup_delay)

        while not self._stop.is_set():
            wake = next_check
            if not election_started:
                wake = min(wake, election_at)
            if self.bully.next_deadline is not None:
                wake = min(wake, self.bully.next_deadline)

            try:
                msg = self._inbox.get(timeout=max(0.0, wake - time.monotonic()))
            except queue.Empty:
                msg = None
            if self._stop.is_set():
                break

            now = time.monotonic()
            if msg is not None:
                self._handle(msg, now)

            if not election_started and now >= election_at:
                election_started = True
                self.bully.start_election(now, "arranque")

            self.bully.on_tick(now)

            if now >= next_check:
                next_check = now + cfg.check_interval
                if election_started:
                    self._check_leader_alive(now)
                    if self.bully.is_leader:
                        self._check_nodes(now)
            if now >= next_status:
                next_status = now + cfg.status_interval
                self._log_status(now)

        self._shutdown()

    def _shutdown(self):
        logger.info("[STOP] watchdog %d deteniéndose", self.cfg.wd_id)
        self.heartbeat.stop()
        self.transport.stop()

    def _handle(self, msg, now):
        kind = msg.get("t")
        if kind == protocol.HEARTBEAT:
            name = msg.get("name")
            if name and name != self.cfg.my_name:
                self.monitor.on_heartbeat(name, now)
        elif kind == protocol.RESTARTING:
            name = msg.get("name")
            self.monitor.start_cooldown(name, now)
            if msg.get("by") != self.cfg.wd_id:
                logger.info(
                    "[COOLDOWN] el líder (watchdog %s) reinicia %s: cooldown de %.0fs",
                    msg.get("by"), name, self.cfg.restart_cooldown,
                )
        else:
            self.bully.on_message(msg, now)

    def _on_leader_change(self, leader_id, role):
        now = time.monotonic()
        if role is Role.LEADER:
            alive, total, _ = self.monitor.counts(now)
            logger.info(
                "[ROLE] empiezo a monitorear: %d/%d nodos vivos según mis heartbeats", alive, total
            )
        else:
            self.monitor.touch(self.cfg.wd_name(leader_id), now)

    def _check_leader_alive(self, now):
        bully = self.bully
        if bully.is_leader or bully.phase is not Phase.IDLE or bully.leader_id is None:
            return
        leader_name = self.cfg.wd_name(bully.leader_id)
        silence = self.monitor.silence(leader_name, now)
        if silence is not None and silence > self.cfg.node_timeout:
            logger.warning(
                "[LEADER] %s sin heartbeat hace %.1fs (timeout %.1fs): lo doy por caído",
                leader_name, silence, self.cfg.node_timeout,
            )
            bully.on_leader_silent(now)

    def _check_nodes(self, now):
        for name in self.monitor.dead_nodes(now):
            silence = self.monitor.silence(name, now)
            logger.warning(
                "[MONITOR] %s sin heartbeat hace %.1fs (timeout %.1fs) -> CAÍDO",
                name, silence, self.cfg.node_timeout,
            )
            self.monitor.mark_down(name)
            self.monitor.start_cooldown(name, now)
            self.transport.broadcast(
                {"t": protocol.RESTARTING, "name": name, "by": self.cfg.wd_id}
            )
            logger.info(
                "[RESTART] ordeno reiniciar %s; cooldown de %.0fs avisado a los demás watchdogs",
                name, self.cfg.restart_cooldown,
            )
            self.restarter.enqueue(name)

    def _log_status(self, now):
        alive, total, cooling = self.monitor.counts(now)
        if self.bully.is_leader:
            logger.info(
                "[STATUS] LÍDER (watchdog %d) | nodos vivos %d/%d | en cooldown: %s",
                self.cfg.wd_id, alive, total, cooling or "ninguno",
            )
        else:
            logger.info(
                "[STATUS] FOLLOWER de watchdog %s | fase=%s | nodos vivos %d/%d",
                self.bully.leader_id, self.bully.phase.value, alive, total,
            )
