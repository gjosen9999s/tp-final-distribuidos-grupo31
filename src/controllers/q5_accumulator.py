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
        self.persist_ack_batch_size = max(1, int(os.getenv("PERSIST_ACK_BATCH_SIZE", "50")))
        self._states = {}
        self._closed_clients = set()

        self._pending_acks = []
        self._dirty_deltas = {}
        self._reserved_seqs = {}
        self._seq_reserve_step = max(1, env.seq_reserve_step())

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

        if self.store is not None:
            self._restore_from_store()

        logger.info(
            "START node=%s counters=%s persistence=%s",
            self.node_id,
            self.q5_counters_qty,
            self.store is not None,
        )

    def _restore_from_store(self):
        # cargar primero el estado "global", este es el estado
        # de metricas del nodo, no de los clientes atendidos.
        snap_g, deltas_g, _ = self.store.load("global")
        if snap_g is not None:
            self._closed_clients = set(snap_g.get("closed_clients", ()))
            self._reserved_seqs = dict(snap_g.get("reserved_seqs", {}))

        for delta in deltas_g:
            if "closed_client" in delta:
                cid = delta["closed_client"]
                self._closed_clients.add(cid)
                self._reserved_seqs.pop(cid, None)
            if "reserved_seq" in delta:
                cid, reserved = delta["reserved_seq"]
                if cid not in self._closed_clients and reserved > self._reserved_seqs.get(cid, 0):
                    self._reserved_seqs[cid] = reserved

        with self._msg_seq_lock:
            for cid, reserved in self._reserved_seqs.items():
                self._msg_seq[cid] = reserved

        # cargar cada cliente vivo, ignoramos los clientes
        # que ya habiamos marcado como "cerrados" porque llego toda
        # su data a procesar.
        for scope in self.store.list_scopes():
            if scope == "global" or not scope.startswith("client_"):
                continue
            raw_id = scope.split("_", 1)[1]
            if not raw_id.isdigit():
                continue
            client_id = int(raw_id)

            if client_id in self._closed_clients:
                self.store.clear(scope)
                continue

            snap, deltas, _ = self.store.load(scope)
            state = _ClientState()
            dedup_data = None
            if snap is not None:
                state.partial_words_sum = snap["partial_words_sum"]
                state.partial_article_qty = snap["partial_article_qty"]
                state.processed = snap["processed"]
                state.total = snap["total"]
                state.dones = set(snap["dones"])
                state.seen_articles = set(snap["seen_articles"])
                dedup_data = snap.get("dedup")

            for delta in deltas:
                state.partial_words_sum += delta.get("words_sum_delta", 0)
                state.partial_article_qty += delta.get("article_qty_delta", 0)
                state.processed += delta.get("processed_delta", 0)
                state.total += delta.get("total_delta", 0)
                state.dones.update(delta.get("dones_add", ()))
                state.seen_articles.update(delta.get("seen_articles_add", ()))
                if "dedup" in delta:
                    dedup_data = delta["dedup"]

            if dedup_data:
                with self.deduplicate.lock:
                    for origin, (highest, seen) in dedup_data.items():
                        self.deduplicate.states[(client_id, origin)] = {
                            "highest": highest,
                            "seen": set(seen),
                        }

            self._states[client_id] = state

    def run(self):
        try:
            super().run()
        finally:
            if self.store is not None:
                self.store.close()

    def stop(self):
        super().stop()
        if self.store is not None and self._control_thread is None:
            self.store.close()

    def is_closed(self, client_id):
        with self._lock:
            return client_id in self._closed_clients

    def _state(self, client_id):
        state = self._states.get(client_id)
        if state is None:
            state = _ClientState()
            self._states[client_id] = state
        return state

    def next_msg_seq(self, client_id: int) -> int:
        seq = super().next_msg_seq(client_id)
        if self.store is not None and seq > self._reserved_seqs.get(client_id, 0):
            step = self._seq_reserve_step
            new_reserved = ((seq // step) + 1) * step
            cid = self.store.append_wal("global", {"reserved_seq": (client_id, new_reserved)})
            self._reserved_seqs[client_id] = new_reserved
            if self.store.should_compact("global"):
                self.store.save_snapshot(
                    "global",
                    {
                        "closed_clients": set(self._closed_clients),
                        "reserved_seqs": dict(self._reserved_seqs),
                    },
                    checkpoint_id=cid,
                )
        return seq

    def _dirty_delta(self, client_id):
        delta = self._dirty_deltas.get(client_id)
        if delta is None:
            delta = {
                "words_sum_delta": 0,
                "article_qty_delta": 0,
                "processed_delta": 0,
                "total_delta": 0,
                "dones_add": [],
                "seen_articles_add": [],
            }
            self._dirty_deltas[client_id] = delta
        return delta

    def _export_dedup(self, client_id):
        with self.deduplicate.lock:
            return {
                origin: (st["highest"], set(st["seen"]))
                for (cid, origin), st in self.deduplicate.states.items()
                if cid == client_id
            }

    def _persist_dirty_locked(self):
        if self.store is None or not self._dirty_deltas:
            self._dirty_deltas.clear()
            return

        for client_id, delta in list(self._dirty_deltas.items()):
            if client_id in self._closed_clients or client_id not in self._states:
                continue
            scope = f"client_{client_id}"
            state = self._states[client_id]
            delta["dedup"] = self._export_dedup(client_id)
            cid = self.store.append_wal(scope, delta)
            if self.store.should_compact(scope):
                self.store.save_snapshot(
                    scope,
                    {
                        "partial_words_sum": state.partial_words_sum,
                        "partial_article_qty": state.partial_article_qty,
                        "processed": state.processed,
                        "total": state.total,
                        "dones": set(state.dones),
                        "seen_articles": set(state.seen_articles),
                        "dedup": delta["dedup"],
                    },
                    checkpoint_id=cid,
                )
        self._dirty_deltas.clear()

    def _flush_batch(self):
        with self._lock:
            self._persist_dirty_locked()
            acks = list(self._pending_acks)
            self._pending_acks.clear()
        for ack_fn in acks:
            ack_fn()

    def _on_data(self, body, ack, nack):
        try:
            if body[0] >= CTRL_EOF:
                msg_type, client_id, message = control.deserialize(body)
                self.handle_control(msg_type, client_id, message, False)
            else:
                msg_type, client_id, origin_node, msg_seq, message = internal.deserialize(body)
                if msg_type != InternalType.WORDCOUNT_SUM:
                    raise ValueError(f"Mensaje desconocido: {msg_type}")
                if self.deduplicate.is_duplicate(client_id, origin_node, msg_seq):
                    if self.store is None:
                        ack()
                    else:
                        with self._lock:
                            self._pending_acks.append(ack)
                            should_flush = len(self._pending_acks) >= self.persist_ack_batch_size
                        if should_flush:
                            self._flush_batch()
                    return
                self.handle_article(
                    client_id,
                    {
                        "originNode": origin_node,
                        "msgSeq": msg_seq,
                        "articleId": message["articleId"],
                        "wordCount": message["wordCount"],
                    },
                )

            if self.store is None:
                ack()
                return

            with self._lock:
                self._pending_acks.append(ack)
                should_flush = (
                    client_id in self._closed_clients
                    or len(self._pending_acks) >= self.persist_ack_batch_size
                )
            if should_flush:
                self._flush_batch()
        except Exception:
            logger.exception("Error procesando mensaje en q5_accumulator")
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
            if client_id in self._closed_clients:
                return

            state = self._state(client_id)
            delta = self._dirty_delta(client_id) if self.store is not None else None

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
            if client_id in self._closed_clients:
                return

            state = self._state(client_id)
            key = (CTRL_Q5_COUNTER, node_id)
            if key in state.dones:
                return

            state.dones.add(key)
            state.total += quantity
            if self.store is not None:
                delta = self._dirty_delta(client_id)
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
        if client_id in self._closed_clients:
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
        self._dirty_deltas.pop(client_id, None)
        self._closed_clients.add(client_id)
        self._reserved_seqs.pop(client_id, None)
        self._states.pop(client_id, None)
        self.deduplicate.clear_client(client_id)

        if self.store is not None:
            # registrar cierre en "global" antes de borrar "client_<id>"
            cid = self.store.append_wal("global", {"closed_client": client_id})
            if self.store.should_compact("global"):
                self.store.save_snapshot(
                    "global",
                    {
                        "closed_clients": set(self._closed_clients),
                        "reserved_seqs": dict(self._reserved_seqs),
                    },
                    checkpoint_id=cid,
                )
            # borrar carpeta del cliente en disco
            self.store.clear(f"client_{client_id}")
