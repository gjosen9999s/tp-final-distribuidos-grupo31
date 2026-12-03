"""Q4: cuenta abstracts distintos por palabra y emite top-20 parcial."""

import heapq
import logging
import os
from collections import Counter
from dataclasses import dataclass, field

from common.protocol.constants import (
    CTRL_EOF,
    CTRL_Q4_COUNTER,
    CTRL_TOKENIZER,
    ControlType,
    InternalType,
)
from common.protocol.control import serializer as control
from common.protocol.internal import serializer as internal
from common.config import env
from common.storage import StateStore
from common.storage.persistence_flow import PersistenceFlow
from controllers.base.controller import Controller

logger = logging.getLogger("Q4Counter")

TOP_SIZE = int(os.getenv("TOP_SIZE", "20"))
PROGRESS_EVERY = max(1, int(os.getenv("Q4_PROGRESS_EVERY", "100000")))

def top_words(counts, size=TOP_SIZE):
    return heapq.nsmallest(size, counts.items(), key=lambda item: (-item[1], item[0]))

@dataclass
class _ClientState:
    counts: Counter = field(default_factory=Counter)
    processed: int = 0
    total: int = 0
    dones: set = field(default_factory=set)
    closed: bool = False
    eof_received: bool = False
    seen_articles: set = field(default_factory=set)
    warned: bool = False


class Q4Counter(Controller):
    def __init__(self, *args, out_queues=None, state_store=None, **kwargs):
        super().__init__(*args, **kwargs)

        if self.out_mw is None:
            raise ValueError("Q4 Counter necesita OUT_QUEUE")

        self.tokenizers = max(1, int(os.getenv("TOKENIZER_COUNT", "1")))
        self.join_count = max(1, int(os.getenv("JOIN_COUNT", "1")))

        self._own_queues = []
        if out_queues is not None:
            self.out_queues = list(out_queues)
        elif self.join_count > 1:
            from common.middleware.middleware_rabbitmq import (
                MessageMiddlewareQueueRabbitMQ,
            )

            base = os.getenv("OUT_QUEUE", "Q4_Shared")
            mom_host = os.getenv("MOM_HOST", "localhost")
            self._own_queues = [
                MessageMiddlewareQueueRabbitMQ(mom_host, f"{base}_{index}")
                for index in range(self.join_count)
            ]
            self.out_queues = self._own_queues
        else:
            self.out_queues = [self.out_mw]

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
            f"[Q4Counter] Iniciado nodo {self.node_id} "
            f"(tokenizers={self.tokenizers}, joins={len(self.out_queues)}, top={TOP_SIZE}, "
            f"persistence={self.store is not None})"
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
            delta = {
                "counts_add": Counter(),
                "processed_add": 0,
                "total_add": 0,
                "total_set": None,
                "dones_add": [],
                "seen_add": [],
            }
            self._deltas[client_id] = delta
        return delta

    def snapshot_client(self, client_id):
        with self._lock:
            state = self._state(client_id)
            return {
                "counts": Counter(state.counts),
                "processed": state.processed,
                "total": state.total,
                "dones": set(state.dones),
                "seen_articles": set(state.seen_articles),
                "warned": state.warned,
                "closed": state.closed,
                "eof_received": state.eof_received,
                "dedup": self.deduplicate.snapshot_client(client_id),
            }

    def restore_client(self, client_id, state):
        if not state:
            return

        with self._lock:
            current = self._state(client_id)
            current.counts = Counter(state["counts"])
            current.processed = state["processed"]
            current.total = state["total"]
            current.dones = set(state["dones"])
            current.seen_articles = set(state["seen_articles"])
            current.warned = state["warned"]
            current.closed = state["closed"]
            current.eof_received = state.get("eof_received", False)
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
            state.counts.update(delta.get("counts_add", ()))
            state.processed += delta.get("processed_add", 0)
            if delta.get("total_set") is not None:
                state.total = delta["total_set"]
                state.eof_received = True
            else:
                state.total += delta.get("total_add", 0)
            state.dones.update(delta.get("dones_add", ()))
            state.seen_articles.update(delta.get("seen_add", ()))
            state.warned = state.warned or delta.get("warned", False)
            state.closed = state.closed or delta.get("closed", False)
            self.deduplicate.apply_delta_client(client_id, delta.get("dedup"))

    def handle_control(self, msg_type, client_id, message, from_control):
        if self.persistence is not None:
            self.persistence.mark_dirty(client_id)
        if msg_type == ControlType.EOF:
            self._handle_eof(client_id, message)
        else:
            self._handle_done(msg_type, client_id, message)

    def _handle_eof(self, client_id, message):
        with self._lock:
            state = self._state(client_id)
            if state.closed:
                return
            state.total = message["total"]
            state.eof_received = True
            self._delta(client_id)["total_set"] = state.total
            self._emit_if_ready(client_id, state)

    def _handle_data_message(self, msg_type, client_id, origin_node, msg_seq, message):
        # Por esta cola llegan WORD_Q4; los DONE vienen por control.
        if msg_type != InternalType.WORD_Q4:
            raise ValueError(f"tipo inesperado para Q4 Counter: {msg_type}")

        self._handle_wordlist(
            client_id, origin_node, msg_seq,
            message["articleId"], message["wordlist"]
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
            logger.exception(f"[Q4Counter] Error procesando mensaje (nodo {self.node_id})")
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

    def _handle_wordlist(self, client_id, origin_node, msg_seq, article_id, wordlist):
        with self._lock:
            state = self._state(client_id)
            if state.closed:
                return

            delta = self._delta(client_id)

            if article_id not in state.seen_articles:
                state.seen_articles.add(article_id)
                delta["seen_add"].append(article_id)

                # Sumo todas las palabaras de la lista
                for word in wordlist:
                    state.counts[word] += 1
                    delta["counts_add"][word] += 1

                state.processed += len(wordlist)
                delta["processed_add"] += len(wordlist)

            if len(state.seen_articles) % PROGRESS_EVERY == 0:
                logger.info(
                    "[Q4Counter] PROGRESS client=%s node=%s articles=%s "
                    "total_articles=%s dones=%s/%s distintas=%s",
                    client_id,
                    self.node_id,
                    len(state.seen_articles),
                    state.total,
                    len(state.dones),
                    self.tokenizers,
                    len(state.counts),
                )

            self._emit_if_ready(client_id, state)

    def _handle_done(self, msg_type, client_id, message):
        if msg_type != ControlType.DONE:
            return

        if message["controllerType"] != CTRL_TOKENIZER:
            return

        with self._lock:
            state = self._state(client_id)
            if state.closed:
                return

            key = (message["controllerType"], message["nodeId"])
            if key in state.dones:
                return

            state.dones.add(key)
            delta = self._delta(client_id)
            delta["dones_add"].append(key)
            logger.info(
                "[Q4Counter] DONE client=%s from_tokenizer=%s dones=%s/%s "
                "total_articles=%s articles=%s",
                client_id,
                message["nodeId"],
                len(state.dones),
                self.tokenizers,
                state.total,
                len(state.seen_articles),
            )
            
            self._emit_if_ready(client_id, state)

    def _emit_if_ready(self, client_id, state):
        if state.closed:
            return

        if not state.eof_received:
            return

        if len(state.dones) < self.tokenizers:
            return

        articles = len(state.seen_articles)
        if articles < state.total:
            return

        if articles > state.total and not state.warned:
            state.warned = True
            logger.warning(
                f"[Q4Counter] Cliente ID={client_id}: llegaron {articles} artículos "
                f"pero los DONE informan {state.total} (reentrega tras crash); "
                "se cierra igual porque seen_articles deduplica"
            )

        top = top_words(state.counts)
        queue = self.out_queues[client_id % len(self.out_queues)]
        
        msg_seq = self.next_msg_seq(client_id)

        queue.send(internal.serialize_q4_partial_message(client_id, self.origin_node, msg_seq, self.node_id, top))
        msg_seq = self.next_msg_seq(client_id)
        queue.send(
            control.serialize_done(
                client_id,
                self.origin_node,
                msg_seq,
                CTRL_Q4_COUNTER,
                self.node_id,
                1,
            )
        )

        logger.info(
            f"[Q4Counter] Cliente ID={client_id} cerrado (nodo {self.node_id}): "
            f"{state.processed} palabras, {len(state.counts)} distintas, "
            f"top parcial enviado a {getattr(queue, 'queue_name', 'Q4_Shared')} "
            f"(primero={top[0] if top else None})"
        )

        self._close_persistence(client_id)
        state.counts = Counter()
        state.seen_articles.clear()
        state.closed = True

    def handle_article(self, client_id, article):
        pass

    def _is_client_closed(self, client_id):
        if self.persistence is not None and self.persistence.is_closed(client_id):
            return True
        with self._lock:
            return self._state(client_id).closed

    def stop(self):
        super().stop()
        for queue in self._own_queues:
            try:
                queue.close()
            except Exception:
                pass