"""Algoritmo Bully

Gana siempre el ID más alto vivo

utiliza callbacks para enviar mensajes y es manejada por un único event loop por lo que no necesita locks.

Mensajes (dicts):
    {"t": "election", "from": id}    pregunta a los IDs mayores
    {"t": "answer",   "from": id}    "estoy vivo, yo me encargo"
    {"t": "coord",    "leader": id}  anuncio de líder
"""
import logging
from enum import Enum

from common.health import protocol

logger = logging.getLogger("bully")


class Role(Enum):
    FOLLOWER = "FOLLOWER"
    LEADER = "LEADER"


class Phase(Enum):
    IDLE = "IDLE"
    AWAITING_ANSWER = "AWAITING_ANSWER"
    AWAITING_COORDINATOR = "AWAITING_COORDINATOR"


class Bully:
    def __init__(
        self,
        my_id,
        peer_ids,
        send_to,
        broadcast,
        on_leader_change,
        answer_timeout,
        coordinator_timeout,
    ):
        self.my_id = my_id
        self.higher_ids = sorted(p for p in peer_ids if p > my_id)
        self._send_to = send_to
        self._broadcast = broadcast
        self._on_leader_change = on_leader_change
        self.answer_timeout = answer_timeout
        self.coordinator_timeout = coordinator_timeout

        self.role = Role.FOLLOWER
        self.phase = Phase.IDLE
        self.leader_id = None
        self._deadline = None

    @property
    def is_leader(self):
        return self.role is Role.LEADER

    @property
    def next_deadline(self):
        """Instante (monotonic) del próximo timeout de elección, o None."""
        return self._deadline

    def start_election(self, now, reason):
        logger.info("[ELECTION] iniciando elección (motivo: %s)", reason)
        self.leader_id = None
        if not self.higher_ids:
            logger.info("[ELECTION] no existen IDs mayores al mío (%d)", self.my_id)
            self._become_leader()
            return
        self.phase = Phase.AWAITING_ANSWER
        self._deadline = now + self.answer_timeout
        for peer in self.higher_ids:
            self._send_to(peer, {"t": protocol.ELECTION, "from": self.my_id})
        logger.info(
            "[ELECTION] -> ELECTION enviado a %s; espero ANSWER (%.1fs)",
            self.higher_ids, self.answer_timeout,
        )

    def on_leader_silent(self, now):
        """El líder conocido dejó de emitir heartbeats."""
        if self.role is Role.FOLLOWER and self.phase is Phase.IDLE and self.leader_id is not None:
            self.start_election(now, f"líder {self.leader_id} sin heartbeat")

    def on_tick(self, now):
        """Debe llamarse periódicamente: resuelve los timeouts de elección."""
        if self._deadline is None or now < self._deadline:
            return
        if self.phase is Phase.AWAITING_ANSWER:
            logger.info("[ELECTION] timeout esperando ANSWER: ningún ID mayor respondió")
            self._become_leader()
        elif self.phase is Phase.AWAITING_COORDINATOR:
            logger.warning(
                "[ELECTION] timeout esperando COORDINATOR: el ID mayor que respondió no anunció líder"
            )
            self.start_election(now, "timeout esperando COORDINATOR")

    def on_message(self, msg, now):
        kind = msg.get("t")
        if kind == protocol.ELECTION:
            self._on_election(msg["from"], now)
        elif kind == protocol.ANSWER:
            self._on_answer(msg["from"], now)
        elif kind == protocol.COORDINATOR:
            self._on_coordinator(msg["leader"], now)

    def _on_election(self, sender, now):
        if sender == self.my_id:
            return
        logger.info("[ELECTION] <- ELECTION de watchdog %d", sender)
        if sender > self.my_id:
            logger.warning("[ELECTION] ELECTION de un ID mayor (%d): se ignora", sender)
            return
        self._send_to(sender, {"t": protocol.ANSWER, "from": self.my_id})
        logger.info("[ELECTION] -> ANSWER enviado a watchdog %d", sender)
        if self.is_leader:
            self._send_to(sender, {"t": protocol.COORDINATOR, "leader": self.my_id})
            logger.info("[ELECTION] soy líder: -> COORDINATOR reenviado a watchdog %d", sender)
        elif self.phase is Phase.IDLE:
            self.start_election(now, f"recibí ELECTION de {sender}")

    def _on_answer(self, sender, now):
        if sender == self.my_id:
            return
        logger.info("[ELECTION] <- ANSWER de watchdog %d", sender)
        if self.phase is Phase.AWAITING_ANSWER:
            self.phase = Phase.AWAITING_COORDINATOR
            self._deadline = now + self.coordinator_timeout
            logger.info(
                "[ELECTION] hay un ID mayor vivo: espero su COORDINATOR (%.1fs)",
                self.coordinator_timeout,
            )

    def _on_coordinator(self, leader, now):
        if leader == self.my_id:
            return
        logger.info("[ELECTION] <- COORDINATOR: líder = watchdog %d", leader)
        if leader < self.my_id:
            if self.is_leader:
                logger.info("[ELECTION] watchdog %d se proclamó líder pero mi ID es mayor: reafirmo liderazgo", leader)
                self._broadcast({"t": protocol.COORDINATOR, "leader": self.my_id})
            elif self.phase is Phase.IDLE:
                self.start_election(now, f"COORDINATOR de un ID menor ({leader})")
            return
        changed = self.role is not Role.FOLLOWER or self.leader_id != leader
        self.role = Role.FOLLOWER
        self.leader_id = leader
        self.phase = Phase.IDLE
        self._deadline = None
        if changed:
            logger.info("[ROLE] soy FOLLOWER de watchdog %d", leader)
            self._on_leader_change(leader, Role.FOLLOWER)

    def _become_leader(self):
        self.role = Role.LEADER
        self.leader_id = self.my_id
        self.phase = Phase.IDLE
        self._deadline = None
        logger.info("[ROLE] *** soy el LÍDER (watchdog %d) ***", self.my_id)
        self._broadcast({"t": protocol.COORDINATOR, "leader": self.my_id})
        logger.info("[ELECTION] -> COORDINATOR(%d) enviado a todos los watchdogs", self.my_id)
        self._on_leader_change(self.my_id, Role.LEADER)
