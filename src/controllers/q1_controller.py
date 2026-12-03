"""Q1: artículos en inglés hasta 2020."""

import logging
import os
from collections import Counter

from common.config import env
from common.middleware.group import GroupCoordinator
from common.protocol.constants import (
    CTRL_EOF,
    CTRL_Q1,
    FLAG_IS_LAST_PART,
    LANG_EN,
    InternalType,
    ResultType,
)
from common.protocol.control import serializer as control
from common.protocol.external import serializer as external
from common.protocol.internal import serializer as internal
from common.storage import StateStore
from common.storage.persistence_flow import PersistenceFlow
from controllers.base.controller import Controller

logger = logging.getLogger("q1")
PROGRESS_EVERY = 5000


class Q1Controller(Controller):
    def __init__(self, *args, state_store=None, **kwargs):
        super().__init__(*args, **kwargs)
        self._seen = Counter()
        self._matched = Counter()
        self.group = GroupCoordinator(
            controller_type=CTRL_Q1,
            node_id=self.node_id,
            progress_batch_size=self.progress_batch_size,
            controller_count=self.controller_count,
            control_out=self.control_out,
            done_sender=self._send_done,
            origin_node=self.origin_node,
            next_msg_seq=self.next_msg_seq,
        )
        # Control de duplicados logicos
        self.emitted_article_ids = {}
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
            if self.out_mw is not None and hasattr(self.out_mw, "enable_transactions"):
                self.out_mw.enable_transactions()

        logger.info(
            "START node=%s/%s persistence=%s",
            self.node_id,
            self.controller_count,
            self.store is not None,
        )

    def _delta(self, client_id):
        delta = self._deltas.get(client_id)
        if delta is None:
            delta = {"seen_delta": 0, "matched_delta": 0, "emitted_add": []}
            self._deltas[client_id] = delta
        return delta

    def snapshot_client(self, client_id):
        with self._lock:
            return {
                "seen": self._seen[client_id],
                "matched": self._matched[client_id],
                "emitted_article_ids": set(self.emitted_article_ids.get(client_id, set())),
                "group": self.group.snapshot_state(client_id),
                "dedup": self.deduplicate.snapshot_client(client_id),
                "group_dedup": self.group.deduplicate.snapshot_client(client_id),
            }

    def restore_client(self, client_id, state):
        if not state:
            return

        with self._lock:
            self._seen[client_id] = state["seen"]
            self._matched[client_id] = state["matched"]
            self.emitted_article_ids[client_id] = set(state["emitted_article_ids"])
            self._deltas.pop(client_id, None)
            self.group.restore_state(client_id, state.get("group"))
            self.deduplicate.restore_client(client_id, state.get("dedup"))
            self.group.deduplicate.restore_client(client_id, state.get("group_dedup"))

    def pop_delta(self, client_id):
        with self._lock:
            delta = self._deltas.pop(client_id, None) or {}
            delta["group"] = self.group.snapshot_state(client_id)
            delta["dedup"] = self.deduplicate.pop_delta_client(client_id)
            delta["group_dedup"] = self.group.deduplicate.pop_delta_client(client_id)
            return delta

    def apply_delta(self, client_id, delta):
        if not delta:
            return

        with self._lock:
            self._seen[client_id] += delta.get("seen_delta", 0)
            self._matched[client_id] += delta.get("matched_delta", 0)
            emitted_add = delta.get("emitted_add")
            if emitted_add:
                self.emitted_article_ids.setdefault(client_id, set()).update(emitted_add)
            if delta.get("group") is not None:
                self.group.restore_state(client_id, delta["group"])
            self.deduplicate.apply_delta_client(client_id, delta.get("dedup"))
            self.group.deduplicate.apply_delta_client(client_id, delta.get("group_dedup"))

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

    def _flush_outbound_locked(self):
        if self.out_mw is not None and hasattr(self.out_mw, "commit"):
            self.out_mw.commit()

    def flush_outbound(self):
        with self._lock:
            self._flush_outbound_locked()

    def _send_done(self, client_id, quantity):
        logger.info(
            "DONE client=%s node=%s emitted=%s",
            client_id,
            self.node_id,
            quantity,
        )
        msg_seq = self.next_msg_seq(client_id)
        self.out_mw.send(
            control.serialize_done(
                client_id,
                self.origin_node,
                msg_seq,
                CTRL_Q1,
                self.node_id,
                quantity,
            )
        )
        self._flush_outbound_locked()
        if self.persistence is not None:
            self.persistence.close_client(client_id)
        self.emitted_article_ids.pop(client_id, None)
        self._deltas.pop(client_id, None)
        self._seen.pop(client_id, None)
        self._matched.pop(client_id, None)
        self.deduplicate.clear_client(client_id)

    def _is_client_closed(self, client_id):
        if self.persistence is not None and self.persistence.is_closed(client_id):
            return True
        return self.group.is_closed(client_id)

    def _on_data(self, body, ack, nack):
        if self.persistence is None:
            super()._on_data(body, ack, nack)
            return

        try:
            if body[0] >= CTRL_EOF:
                msg_type, client_id, message = control.deserialize(body)
                if not self.persistence.is_closed(client_id):
                    self.handle_control(msg_type, client_id, message, False)
            else:
                msg_type, client_id, origin_node, msg_seq, article = internal.deserialize(body)
                if msg_type != InternalType.ARTICLE:
                    raise ValueError(f"tipo interno inesperado: {msg_type}")

                if self.persistence.is_closed(client_id):
                    if self.persistence.queue_ack(client_id, ack):
                        self.persistence.flush()
                    return

                if self.deduplicate.is_duplicate(client_id, origin_node, msg_seq):
                    self.persistence.mark_dirty(client_id)
                    if self.persistence.queue_ack(client_id, ack):
                        self.persistence.flush()
                    return

                self.handle_article(client_id, article)

            if self.persistence.queue_ack(client_id, ack):
                self.persistence.flush()
        except Exception:
            nack()

    def _on_control(self, body, ack, nack):
        if self.persistence is None:
            super()._on_control(body, ack, nack)
            return

        try:
            msg_type, client_id, message = control.deserialize(body)
            self.handle_control(msg_type, client_id, message, True)
            self.persistence.persist_dirty()
            self.persistence.persist_client(client_id)
            self.persistence.schedule_flush(self.in_mw)
            ack()
        except Exception:
            nack()

    def handle_article(self, client_id, article):
        # El lock es porque esto lo llaman dos hilos (de datos y de control).
        with self._lock:
            if self._is_client_closed(client_id):
                return

            if self.persistence is not None:
                self.persistence.mark_dirty(client_id)

            self._seen[client_id] += 1
            delta = self._delta(client_id)
            delta["seen_delta"] += 1

            if self._matches(article):

                emitted = self.emitted_article_ids.setdefault(client_id, set())
                if article.articleId in emitted:
                    self.group.on_processed(client_id)
                    return
                emitted.add(article.articleId)
                delta["emitted_add"].append(article.articleId)
                delta["matched_delta"] += 1
                
                self._matched[client_id] += 1
                # Q1: cada articulo que matchea es un resultado completo.
                logger.debug(
                    "MATCH client=%s node=%s doc=%s",
                    client_id,
                    self.node_id,
                    article.docId,
                )
                self.group.add_emitted(client_id)
                payload = external.serialize_q1_payload(
                    article.url, article.dateModified
                )
                msg_seq = self.next_msg_seq(client_id)
                self.out_mw.send(
                    internal.serialize_result_message(
                        client_id,
                        self.origin_node,
                        msg_seq,
                        article.articleId,
                        ResultType.Q1,
                        article.docId,
                        0,
                        FLAG_IS_LAST_PART,
                        payload,
                    )
                )

            # El group cuenta TODO lo que entra (matchee o no) y reporta
            # cada B; en modo FLUSH reporta cada mensaje.
            self.group.on_processed(client_id)

            if self._seen[client_id] % PROGRESS_EVERY == 0:
                logger.info(
                    "PROGRESS client=%s node=%s seen=%s matched=%s",
                    client_id,
                    self.node_id,
                    self._seen[client_id],
                    self._matched[client_id],
                )

    def handle_control(self, msg_type, client_id, message, from_control):
        with self._lock:
            if self._is_client_closed(client_id):
                return
            if self.persistence is not None:
                self.persistence.mark_dirty(client_id)
            self.group.on_control(msg_type, client_id, message, from_control)

    @staticmethod
    def _matches(article):
        # dateModified es epoch; el año lo saca Article.year.
        # Q1 pide inglés y <= 2020.
        if article.inLanguage != LANG_EN:
            return False
        # 0 = fecha faltante (el cliente manda 0 cuando no hay date_modified).
        if article.dateModified is None or article.dateModified <= 0 or article.url is None:
            return False
        year = article.year
        return year is not None and year <= 2020
