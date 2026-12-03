"""Q5 Accumulator: acumula sum/count de <=2020 de su partición y emite el parcial."""

import logging
import os
from dataclasses import dataclass, field

from common.config import env
from common.protocol.constants import (
    CTRL_EOF,
    CTRL_Q5_ACCUMULATOR,
    CTRL_Q5_COUNTER,
    ControlType,
    InternalType,
)
from common.protocol.control import serializer as control
from common.protocol.internal import serializer as internal
from common.storage import StateStore
from common.storage.persistence_flow import PersistenceFlow
from controllers.base.controller import Controller

logger = logging.getLogger("q5_accumulator")
PROGRESS_EVERY = 5000


# Estado de un cliente dentro de esta particion
@dataclass
class _ClientState:
    partial_words_sum: int = 0
    partial_article_qty: int = 0
    processed: int = 0
    total: int = 0
    dones: set = field(default_factory=set)
    seen_articles: set = field(default_factory=set)
    warned: bool = False


class Q5Accumulator(Controller):
    def __init__(self, *args, state_store=None, **kwargs):
        super().__init__(*args, **kwargs)

        if self.out_mw is None:
            raise ValueError("Q5 Accumulator necesita OUT_QUEUE")

        # Cantidad de Q5Counter que producen para esta particion
        self.q5_counters_qty = max(1, int(os.getenv("COUNTER_COUNT", "1")))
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
            "START node=%s counters=%s persistence=%s",
            self.node_id,
            self.q5_counters_qty,
            self.store is not None,
        )

    def _delta(self, client_id):
        delta = self._deltas.get(client_id)
        if delta is None:
            delta = {
                "words_sum_delta": 0,
                "article_qty_delta": 0,
                "processed_delta": 0,
                "total_delta": 0,
                "dones_add": [],
                "seen_articles_add": [],
            }
            self._deltas[client_id] = delta
        return delta

    def snapshot_client(self, client_id):
        with self._lock:
            state = self._state(client_id)
            return {
                "partial_words_sum": state.partial_words_sum,
                "partial_article_qty": state.partial_article_qty,
                "processed": state.processed,
                "total": state.total,
                "dones": set(state.dones),
                "seen_articles": set(state.seen_articles),
                "warned": state.warned,
                "dedup": self.deduplicate.snapshot_client(client_id),
            }

    def restore_client(self, client_id, state):
        if not state:
            return

        with self._lock:
            current = self._state(client_id)
            current.partial_words_sum = state["partial_words_sum"]
            current.partial_article_qty = state["partial_article_qty"]
            current.processed = state["processed"]
            current.total = state["total"]
            current.dones = set(state["dones"])
            current.seen_articles = set(state["seen_articles"])
            current.warned = state["warned"]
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
            state.partial_words_sum += delta.get("words_sum_delta", 0)
            state.partial_article_qty += delta.get("article_qty_delta", 0)
            state.processed += delta.get("processed_delta", 0)
            state.total += delta.get("total_delta", 0)
            state.dones.update(delta.get("dones_add", ()))
            state.seen_articles.update(delta.get("seen_articles_add", ()))
            state.warned = state.warned or delta.get("warned", False)
            self.deduplicate.apply_delta_client(client_id, delta.get("dedup"))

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

    def _state(self, client_id):
        state = self._states.get(client_id)
        if state is None:
            state = _ClientState()
            self._states[client_id] = state
        return state

    def is_closed(self, client_id):
        if self.persistence is not None and self.persistence.is_closed(client_id):
            return True
        return False

    def _is_client_closed(self, client_id):
        return self.is_closed(client_id)

    def _on_data(self, body, ack, nack):
        try:
            if body[0] >= CTRL_EOF:
                msg_type, client_id, message = control.deserialize(body)
                self.handle_control(msg_type, client_id, message, False)
            else:
                msg_type, client_id, origin_node, msg_seq, message = internal.deserialize(body)
                if msg_type != InternalType.WORDCOUNT_SUM:
                    raise ValueError(f"Mensaje desconocido: {msg_type}")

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

                self.handle_article(
                    client_id,
                    {
                        "originNode": origin_node,
                        "msgSeq": msg_seq,
                        "articleId": message["articleId"],
                        "wordCount": message["wordCount"],
                    },
                )

            if self.persistence is None:
                ack()
            elif self.persistence.queue_ack(client_id, ack):
                self.persistence.flush()
        except Exception:
            logger.exception("Error procesando mensaje en q5_accumulator")
            nack()

    def _on_control(self, body, ack, nack):
        if self.persistence is None:
            super()._on_control(body, ack, nack)
            return

        try:
            msg_type, client_id, message = control.deserialize(body)
            if not self.is_closed(client_id):
                self.handle_control(msg_type, client_id, message, True)
            self.persistence.persist_dirty()
            self.persistence.persist_client(client_id)
            self.persistence.schedule_flush(self.in_mw)
            ack()
        except Exception:
            nack()

    def handle_article(self, client_id, article):
        self._handle_sum(
            client_id,
            article["originNode"],
            article["msgSeq"],
            article["articleId"],
            article["wordCount"],
        )

    def handle_control(self, msg_type, client_id, message, from_control):
        if from_control:
            return
        if msg_type != ControlType.DONE:
            return
        if message["controllerType"] != CTRL_Q5_COUNTER:
            return
        self._handle_done(client_id, message["nodeId"], message["quantity"])

    def _handle_sum(self, client_id, origin_node, msg_seq, article_id, word_count):
        with self._lock:
            if self.is_closed(client_id):
                return

            state = self._state(client_id)
            delta = self._delta(client_id) if self.persistence is not None else None

            if article_id not in state.seen_articles:
                state.seen_articles.add(article_id)
                state.partial_words_sum += word_count
                state.partial_article_qty += 1
                if delta is not None:
                    delta["words_sum_delta"] += word_count
                    delta["article_qty_delta"] += 1
                    delta["seen_articles_add"].append(article_id)

            state.processed += 1
            if delta is not None:
                delta["processed_delta"] += 1

            if state.processed % PROGRESS_EVERY == 0:
                logger.info(
                    "PROGRESS client=%s node=%s processed=%s total=%s dones=%s/%s sum=%s count=%s",
                    client_id,
                    self.node_id,
                    state.processed,
                    state.total,
                    len(state.dones),
                    self.q5_counters_qty,
                    state.partial_words_sum,
                    state.partial_article_qty,
                )

            self._emit_if_ready(client_id, state)

    def _handle_done(self, client_id, node_id, quantity):
        with self._lock:
            if self.is_closed(client_id):
                return

            state = self._state(client_id)
            key = (CTRL_Q5_COUNTER, node_id)
            if key in state.dones:
                return

            state.dones.add(key)
            state.total += quantity
            if self.persistence is not None:
                delta = self._delta(client_id)
                delta["dones_add"].append(key)
                delta["total_delta"] += quantity
            logger.info(
                "DONE_COUNTER client=%s node=%s counter=%s qty=%s dones=%s/%s total=%s processed=%s",
                client_id,
                self.node_id,
                node_id,
                quantity,
                len(state.dones),
                self.q5_counters_qty,
                state.total,
                state.processed,
            )
            self._emit_if_ready(client_id, state)

    def _emit_if_ready(self, client_id, state):
        if self.is_closed(client_id):
            return

        if len(state.dones) < self.q5_counters_qty:
            return

        if state.processed > state.total and not state.warned:
            state.warned = True
            logger.warning(
                "Cliente ID=%s nodo=%s: procesados=%s pero los DONE informan %s",
                client_id,
                self.node_id,
                state.processed,
                state.total,
            )

        if state.processed < state.total:
            return

        words_sum = state.partial_words_sum
        articles_qty = state.partial_article_qty
        processed = state.processed
        total = state.total

        logger.info(
            "DONE client=%s node=%s words_sum=%s articles=%s processed=%s total=%s",
            client_id,
            self.node_id,
            words_sum,
            articles_qty,
            processed,
            total,
        )

        partial_seq = self.next_msg_seq(client_id)
        self.out_mw.send(
            internal.serialize_q5_acc_partial(
                client_id,
                self.origin_node,
                partial_seq,
                words_sum,
                articles_qty,
            )
        )

        done_seq = self.next_msg_seq(client_id)
        self.out_mw.send(
            control.serialize_done(
                client_id,
                self.origin_node,
                done_seq,
                CTRL_Q5_ACCUMULATOR,
                self.node_id,
                1,
            )
        )

        self._cleanup_client(client_id)

    def _cleanup_client(self, client_id):
        if self.persistence is not None:
            self.persistence.close_client(client_id)
        self._deltas.pop(client_id, None)
        self._states.pop(client_id, None)
        self.deduplicate.clear_client(client_id)
