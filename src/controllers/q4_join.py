"""Q4: fusiona los M top parciales y extrae el top-20 global."""

import logging
import os
from collections import Counter
from dataclasses import dataclass, field

from common.config import env
from common.protocol.constants import (
    CTRL_EOF,
    CTRL_Q4_COUNTER,
    CTRL_Q4_JOIN,
    FLAG_IS_LAST_PART,
    ControlType,
    InternalType,
    ResultType,
)
from common.protocol.control import serializer as control
from common.protocol.external import serializer as external
from common.protocol.internal import serializer as internal
from common.storage import StateStore
from common.storage.persistence_flow import PersistenceFlow
from controllers.base.controller import Controller
from controllers.q4_counter import TOP_SIZE, top_words

logger = logging.getLogger("Q4Join")


@dataclass
class _ClientState:
    partials: dict = field(default_factory=dict)
    dones: set = field(default_factory=set)
    closed: bool = False


class Q4Join(Controller):
    def __init__(self, *args, state_store=None, **kwargs):
        super().__init__(*args, **kwargs)

        if self.out_mw is None:
            raise ValueError("Q4 Join necesita OUT_QUEUE")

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
            f"[Q4Join] Iniciado nodo {self.node_id} "
            f"(particiones={self.partitions}, persistence={self.store is not None})"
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
            delta = {"partials_update": {}, "dones_add": []}
            self._deltas[client_id] = delta
        return delta

    def snapshot_client(self, client_id):
        with self._lock:
            state = self._state(client_id)
            return {
                "partials": dict(state.partials),
                "dones": set(state.dones),
                "closed": state.closed,
                "dedup": self.deduplicate.snapshot_client(client_id),
            }

    def restore_client(self, client_id, state):
        if not state:
            return

        with self._lock:
            current = self._state(client_id)
            current.partials = dict(state["partials"])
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
            state.partials.update(delta.get("partials_update", {}))
            state.dones.update(delta.get("dones_add", ()))
            state.closed = state.closed or delta.get("closed", False)
            self.deduplicate.apply_delta_client(client_id, delta.get("dedup"))

    def handle_control(self, msg_type, client_id, message, from_control):
        self._handle_done(msg_type, client_id, message)

    def _handle_data_message(self, msg_type, client_id, origin_node, msg_seq, message):
        # Por Q4_Shared llegan los parciales; los DONE vienen por control.
        if msg_type != InternalType.Q4_PARTIAL:
            raise ValueError(f"tipo inesperado para Q4 Join: {msg_type}")

        self._handle_partial(
            client_id, origin_node, msg_seq, message["nodeId"], message["pairs"]
        )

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
            logger.exception(f"[Q4Join] Error procesando mensaje (nodo {self.node_id})")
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

    def _close_persistence(self, client_id):
        if self.persistence is not None:
            self.persistence.close_client(client_id)

    def _handle_partial(self, client_id, origin_node, msg_seq, node_id, pairs):
        with self._lock:
            state = self._state(client_id)
            if state.closed:
                return

            if node_id in state.partials:
                logger.warning(
                    f"[Q4Join] Cliente ID={client_id}: parcial repetido del Counter {node_id}; se ignora"
                )
                return

            state.partials[node_id] = pairs
            self._delta(client_id)["partials_update"][node_id] = pairs
            logger.info(
                "[Q4Join] PARTIAL client=%s from_counter=%s partials=%s/%s",
                client_id,
                node_id,
                len(state.partials),
                self.partitions,
            )
            self._emit_if_ready(client_id, state)

    def _handle_done(self, msg_type, client_id, message):
        if msg_type != ControlType.DONE:
            return

        if message["controllerType"] != CTRL_Q4_COUNTER:
            return

        with self._lock:
            state = self._state(client_id)
            if state.closed:
                return

            node_id = message["nodeId"]
            if node_id in state.dones:
                return

            state.dones.add(node_id)
            self._delta(client_id)["dones_add"].append(node_id)
            logger.info(
                "[Q4Join] DONE client=%s from_counter=%s dones=%s/%s",
                client_id,
                node_id,
                len(state.dones),
                self.partitions,
            )
            self._emit_if_ready(client_id, state)

    def _emit_if_ready(self, client_id, state):
        if state.closed:
            return

        if len(state.partials) < self.partitions:
            return

        if len(state.dones) < self.partitions:
            return

        merged = Counter()
        for pairs in state.partials.values():
            for word, count in pairs:
                merged[word] += count

        top = top_words(merged, TOP_SIZE)

        msg_seq = self.next_msg_seq(client_id)
        self.out_mw.send(
            internal.serialize_result_message(
                client_id,
                self.origin_node,
                msg_seq,
                0,
                ResultType.Q4,
                0,
                0,
                FLAG_IS_LAST_PART,
                external.serialize_q4_payload(top),
            )
        )
        msg_seq = self.next_msg_seq(client_id)
        self.out_mw.send(
            control.serialize_done(
                client_id,
                self.origin_node,
                msg_seq,
                CTRL_Q4_JOIN,
                self.node_id,
                1,
            )
        )

        logger.info(
            f"[Q4Join] Cliente ID={client_id} cerrado: top-{len(top)} publicado "
            f"({', '.join(f'{word}={count}' for word, count in top[:3])}, ...)"
        )

        self._close_persistence(client_id)
        state.partials = {}
        state.closed = True

    def handle_article(self, client_id, article):
        pass

    def _is_client_closed(self, client_id):
        if self.persistence is not None and self.persistence.is_closed(client_id):
            return True
        with self._lock:
            return self._state(client_id).closed