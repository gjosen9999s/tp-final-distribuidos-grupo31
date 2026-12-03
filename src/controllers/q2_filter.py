"""Q2: filtra year <= 2020 y secciones biography/biographie."""

import logging
import os

from common.config import env
from common.middleware.group import GroupCoordinator
from common.protocol.constants import (
    CTRL_EOF,
    CTRL_Q2_FILTER,
    FLAG_IS_LAST_PART,
    InternalType,
    SECTION_BIOGRAPHIE,
    SECTION_BIOGRAPHY,
    ResultType,
)
from common.protocol.control import serializer as control
from common.protocol.external import serializer as external
from common.protocol.internal import serializer as internal
from common.storage import StateStore
from common.storage.persistence_flow import PersistenceFlow
from controllers.base.controller import Controller
from controllers.image_downloader.wikimedia_client import WikimediaClient

logger = logging.getLogger("Q2Filter")

BIOGRAPHY_MASK = SECTION_BIOGRAPHY | SECTION_BIOGRAPHIE


class Q2Filter(Controller):
    def __init__(
        self,
        *args,
        image_client=None,
        chunk_size=None,
        state_store=None,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.image_client = image_client or WikimediaClient()
        self.chunk_size = max(1, chunk_size or env.result_chunk_size())
        self.emitted_article_ids = {}
        self._deltas = {}
        self.group = GroupCoordinator(
            controller_type=CTRL_Q2_FILTER,
            node_id=self.node_id,
            progress_batch_size=self.progress_batch_size,
            controller_count=self.controller_count,
            control_out=self.control_out,
            done_sender=self._send_done,
            origin_node=self.origin_node,
            next_msg_seq=self.next_msg_seq,
        )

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
            f"[Q2Filter] Iniciado nodo {self.node_id}/{self.controller_count} "
            f"(chunk_size={self.chunk_size} bytes, "
            f"progress_batch={self.progress_batch_size}, "
            f"persistence={self.store is not None})"
        )

    def _delta(self, client_id):
        delta = self._deltas.get(client_id)
        if delta is None:
            delta = {"emitted_add": []}
            self._deltas[client_id] = delta
        return delta

    def snapshot_client(self, client_id):
        with self._lock:
            return {
                "emitted_article_ids": set(
                    self.emitted_article_ids.get(client_id, set())
                ),
                "group": self.group.snapshot_state(client_id),
                "dedup": self.deduplicate.snapshot_client(client_id),
                "group_dedup": self.group.deduplicate.snapshot_client(client_id),
            }

    def restore_client(self, client_id, state):
        if not state:
            return

        with self._lock:
            self.emitted_article_ids[client_id] = set(
                state["emitted_article_ids"]
            )
            self._deltas.pop(client_id, None)
            self.group.restore_state(client_id, state.get("group"))
            self.deduplicate.restore_client(client_id, state.get("dedup"))
            self.group.deduplicate.restore_client(
                client_id, state.get("group_dedup")
            )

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
            emitted_add = delta.get("emitted_add")
            if emitted_add:
                self.emitted_article_ids.setdefault(client_id, set()).update(emitted_add)
            if delta.get("group") is not None:
                self.group.restore_state(client_id, delta["group"])
            self.deduplicate.apply_delta_client(client_id, delta.get("dedup"))
            self.group.deduplicate.apply_delta_client(
                client_id, delta.get("group_dedup")
            )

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

    def _send_done(self, client_id, quantity):
        logger.info(
            f"[Q2Filter] Cliente ID={client_id} cerrado: enviando DONE "
            f"(nodo {self.node_id}, {quantity} resultados emitidos)"
        )
        msg_seq = self.next_msg_seq(client_id)
        self.out_mw.send(
            control.serialize_done(
                client_id,
                self.origin_node,
                msg_seq,
                CTRL_Q2_FILTER,
                self.node_id,
                quantity,
            )
        )
        self._flush_outbound_locked()
        if self.persistence is not None:
            self.persistence.close_client(client_id)
        self.emitted_article_ids.pop(client_id, None)
        self._deltas.pop(client_id, None)
        self.deduplicate.clear_client(client_id)

    def handle_article(self, client_id, article):
        try:
            self._handle_article(client_id, article)
        except Exception:
            logger.exception(
                f"[Q2Filter] Error procesando artículo doc={getattr(article, 'docId', '?')} "
                f"del cliente ID={client_id}"
            )
            raise

    def _handle_article(self, client_id, article):
        with self._lock:
            if self._is_client_closed(client_id):
                return

            matches = self._matches(article)

            if matches and article.articleId is not None:
                emitted = self.emitted_article_ids.get(client_id)
                if emitted is not None and article.articleId in emitted:
                    if self.persistence is not None:
                        self.persistence.mark_dirty(client_id)
                    self.group.on_processed(client_id)
                    return

        image = self.image_client.download(article.imageUrl) if matches else None
        logger.debug(
            f"[Q2Filter] Cliente ID={client_id} doc={article.docId} "
            f"year={article.year} sections={article.sectionsFlags} matches={matches}"
        )
        if matches and not image:
            logger.warning(
                f"[Q2Filter] Cliente ID={client_id} doc={article.docId}: "
                f"sin imagen (url={article.imageUrl!r}); se emite igual con 0 bytes"
            )

        with self._lock:
            if self._is_client_closed(client_id):
                return

            if matches:
                emitted = self.emitted_article_ids.setdefault(client_id, set())
                if article.articleId is None or article.articleId not in emitted:
                    self._send_result(client_id, article, image)
                    if article.articleId is not None:
                        emitted.add(article.articleId)
                        self._delta(client_id)["emitted_add"].append(article.articleId)
                    self.group.add_emitted(client_id)
                    logger.info(
                        f"[Q2Filter] Cliente ID={client_id} MATCH doc={article.docId} "
                        f"name={article.name!r} imagen={len(image or b'')} bytes"
                    )

            if self.persistence is not None:
                self.persistence.mark_dirty(client_id)
            self.group.on_processed(client_id)

    def handle_control(self, msg_type, client_id, message, from_control):
        logger.debug(
            f"[Q2Filter] Control {msg_type} cliente ID={client_id} "
            f"(origen={'control' if from_control else 'datos'})"
        )
        with self._lock:
            if self._is_client_closed(client_id):
                return
            if self.persistence is not None:
                self.persistence.mark_dirty(client_id)
            self.group.on_control(msg_type, client_id, message, from_control)

    def _send_result(self, client_id, article, image):
        payload = external.serialize_q2_payload(
            article.name or "",
            article.url,
            article.imageUrl or "",
            image or b"",
        )
        parts = [
            payload[i : i + self.chunk_size]
            for i in range(0, len(payload), self.chunk_size)
        ]
        for part_id, chunk in enumerate(parts):
            flags = FLAG_IS_LAST_PART if part_id == len(parts) - 1 else 0
            msg_seq = self.next_msg_seq(client_id)
            self.out_mw.send(
                internal.serialize_result_message(
                    client_id,
                    self.origin_node,
                    msg_seq,
                    article.articleId,
                    ResultType.Q2,
                    article.docId,
                    part_id,
                    flags,
                    chunk,
                )
            )

    @staticmethod
    def _matches(article):
        if not article.sectionsFlags or not (article.sectionsFlags & BIOGRAPHY_MASK):
            return False
        if article.dateModified is None or article.dateModified <= 0:
            return False
        if not article.url:
            return False
        year = article.year
        return year is not None and year <= 2020