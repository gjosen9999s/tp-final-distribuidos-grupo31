"""Q3 Join: junta los parciales de todas las particiones."""

import logging
import os
from dataclasses import dataclass, field

from common.protocol.constants import (
    CTRL_EOF,
    CTRL_Q3_JOIN,
    CTRL_Q3_REDUCE,
    FLAG_IS_LAST_PART,
    ControlType,
    InternalType,
    ResultType,
)
from common.protocol.control import serializer as control
from common.protocol.external import serializer as external
from common.protocol.internal import serializer as internal
from common.config import env
from common.storage import StateStore
from common.storage.persistence_flow import PersistenceFlow
from controllers.base.controller import Controller

logger = logging.getLogger("q3_join")



# Estado de un cliente dentro de esta particion
@dataclass
class _ClientState:
    partials: list = field(default_factory=list)
    dones: set = field(default_factory=set)
    closed: bool = False


class Q3Join(Controller):
    def __init__(self, *args, state_store=None, **kwargs):
        super().__init__(*args, **kwargs)

        if self.out_mw is None:
            raise ValueError("Q3 Join necesita OUT_QUEUE")

        # Tiene que coincidir con la cantidad de nodos Q3 Reduce
        self.partitions = max(1, int(os.getenv("PARTITIONS", "1")))
        self._states = {}
        self._deltas = {}

        state_dir = os.getenv("STATE_DIR")
        self.store = state_store or (
            StateStore(
                base_dir=state_dir,
                node_name=f"{self.controller_type}_{self.node_id}",
                compact_every_wal_writes=env.state_compact_every_wal_writes(),
            )
            if state_dir
            else None
        )
        self.persistence = (
            PersistenceFlow(
                self,
                self.store,
                ack_batch_size=int(os.getenv("PERSIST_ACK_BATCH_SIZE", "500")),
                reserve_step=env.seq_reserve_step(),
            )
            if self.store is not None
            else None
        )
        if self.persistence is not None:
            with self._msg_seq_lock:
                for client_id, reserved in self.persistence.reserved_sequences().items():
                    self._msg_seq[client_id] = reserved

        logger.info(
            "START node=%s partitions=%s persistence=%s",
            self.node_id,
            self.partitions,
            self.store is not None,
        )

    def _state(self, client_id):
        state = self._states.get(client_id)
        if state is None:
            state = _ClientState()
            self._states[client_id] = state
        return state

    def _delta(self, client_id):
        delta = self._deltas.get(client_id)
        if delta is None:
            delta = {"partials_add": [], "dones_add": []}
            self._deltas[client_id] = delta
        return delta

    def snapshot_client(self, client_id):
        with self._lock:
            state = self._state(client_id)
            return {
                "partials": list(state.partials),
                "dones": set(state.dones),
                "closed": state.closed,
                "dedup": self.deduplicate.snapshot_client(client_id),
            }

    def restore_client(self, client_id, state):
        if not state:
            return

        with self._lock:
            current = self._state(client_id)
            current.partials = list(state["partials"])
            current.dones = set(state["dones"])
            current.closed = state["closed"]
            self._deltas[client_id] = self._delta(client_id)
            self.deduplicate.restore_client(client_id, state.get("dedup"))

    def pop_delta(self, client_id):
        with self._lock:
            delta = self._deltas.pop(client_id, None)
            if delta is None:
                delta = {}
            delta["dedup"] = self.deduplicate.pop_delta_client(client_id)
            return delta

    def apply_delta(self, client_id, delta):
        with self._lock:
            state = self._state(client_id)
            state.partials.extend(delta.get("partials_add", ()))
            state.dones.update(delta.get("dones_add", ()))
            state.closed = state.closed or delta.get("closed", False)
            self.deduplicate.apply_delta_client(client_id, delta.get("dedup"))

    def handle_control(self, msg_type, client_id, message, from_control):
        self._handle_done(msg_type, client_id, message)

    def _handle_data_message(self, msg_type, client_id, origin_node, msg_seq, message):
        # Por Q3_Shared llegan los parciales; los DONE vienen por control.
        if msg_type != InternalType.Q3_PARTIAL:
            raise ValueError(f"tipo inesperado para Q3 Join: {msg_type}")

        self._handle_partial(client_id, origin_node, msg_seq, message["words"])

    def _on_data(self, body, ack, nack):
        try:
            if body[0] >= CTRL_EOF:
                msg_type, client_id, message = control.deserialize(body)
                if self.persistence is None or not self._is_client_closed(client_id):
                    self.handle_control(msg_type, client_id, message, False)
            else:
                msg_type, client_id, origin_node, msg_seq, message = internal.deserialize(body)

                if self.persistence is not None:
                    if self.persistence.is_closed(client_id):
                        if self.persistence.queue_ack(client_id, ack):
                            self.persistence.flush()
                        return

                    if self.deduplicate.is_duplicate(client_id, origin_node, msg_seq):
                        self.persistence.mark_dirty(client_id)
                        if self.persistence.queue_ack(client_id, ack):
                            self.persistence.flush()
                        return

                    self.persistence.mark_dirty(client_id)

                self._handle_data_message(
                    msg_type, client_id, origin_node, msg_seq, message
                )

            if self.persistence is None:
                ack()
            elif self.persistence.queue_ack(client_id, ack):
                self.persistence.flush()
        except Exception:
            nack()

    def _on_control(self, body, ack, nack):
        if self.persistence is None:
            try:
                msg_type, client_id, message = control.deserialize(body)
                self.handle_control(msg_type, client_id, message, True)
                ack()
            except Exception:
                nack()
            return

        try:
            msg_type, client_id, message = control.deserialize(body)
            if not self._is_client_closed(client_id):
                self.handle_control(msg_type, client_id, message, True)
            self.persistence.persist_dirty()
            self.persistence.persist_client(client_id)
            self.persistence.schedule_flush(self.in_mw)
            ack()
        except Exception:
            nack()

    def next_msg_seq(self, client_id):
        seq = super().next_msg_seq(client_id)
        if self.persistence is not None:
            self.persistence.reserve_sequence(client_id, seq)
        return seq

    def run(self):
        try:
            super().run()
        finally:
            if self.persistence is not None:
                self.persistence.close()

    def stop(self):
        super().stop()
        if self.persistence is not None and self._control_thread is None:
            self.persistence.close()

    def _close_persistence(self, client_id):
        if self.persistence is not None:
            self.persistence.close_client(client_id)

    def _handle_partial(self, client_id, origin_node, msg_seq, words):
        
        with self._lock:
            state = self._state(client_id)
            if state.closed:
                return

            # Un parcial por cada partición. No importa el orden en que lleguen.
            state.partials.append(words)
            self._delta(client_id)["partials_add"].append(words)
            logger.info(
                "PARTIAL client=%s partials=%s/%s",
                client_id,
                len(state.partials),
                self.partitions,
            )
            self._emit_if_ready(client_id, state)

    def _handle_done(self, msg_type, client_id, message):
        
        if msg_type != ControlType.DONE:
            return
        
        if message["controllerType"] != CTRL_Q3_REDUCE:
            return

        with self._lock:
            state = self._state(client_id)
            if state.closed:
                return

            # Deduplica para no contar doble
            node_id = message["nodeId"]
            if node_id in state.dones:
                return

            state.dones.add(node_id)
            self._delta(client_id)["dones_add"].append(node_id)
            logger.info(
                "DONE client=%s node=%s dones=%s/%s",
                client_id,
                node_id,
                len(state.dones),
                self.partitions,
            )
            self._emit_if_ready(client_id, state)

    def _emit_if_ready(self, client_id, state):
        
        # Se espera tener la misma cantidad de datos (parciales) que de Done
        if state.closed:
            return
        
        if len(state.partials) < self.partitions:
            return
        
        if len(state.dones) < self.partitions:
            return

        words = []
        for partial in state.partials:
            words.extend(partial)
        words = sorted(words)
        logger.info(
            "RESULT client=%s words=%s partials=%s dones=%s",
            client_id,
            len(words),
            len(state.partials),
            len(state.dones),
        )

        payload = external.serialize_q3_payload(words)
        msg_seq = self.next_msg_seq(client_id)
        self.out_mw.send(
            internal.serialize_result_message(
                client_id,
                self.origin_node,
                msg_seq,
                0,
                ResultType.Q3,
                0,
                0,
                FLAG_IS_LAST_PART,
                payload,
            )
        )
        # Avisamos al ArticleHandler que Q3 terminó.
        msg_seq = self.next_msg_seq(client_id)
        self.out_mw.send(
            control.serialize_done(
                client_id,
                self.origin_node,
                msg_seq,
                CTRL_Q3_JOIN,
                self.node_id,
                1,
            )
        )
        self._close_persistence(client_id)
        state.closed = True

    # No se usan. Pero se definen dado que se heredan.
    def handle_article(self, client_id, article):
        pass

    def _is_client_closed(self, client_id):
        if self.persistence is not None and self.persistence.is_closed(client_id):
            return True
        with self._lock:
            return self._state(client_id).closed
