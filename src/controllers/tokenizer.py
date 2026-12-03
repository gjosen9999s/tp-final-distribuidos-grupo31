"""Extrae palabras no-stopword del abstract y las reparte por hash."""

import logging
import os
import re
import zlib
from collections import Counter

from nltk.corpus import stopwords

from common.config import env
from common.middleware.group import GroupCoordinator
from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol.constants import CTRL_EOF, CTRL_TOKENIZER, InternalType
from common.protocol.control import serializer as control
from common.protocol.internal import serializer as internal
from common.storage import StateStore
from common.storage.persistence_flow import PersistenceFlow
from controllers.base.controller import Controller

# Las stopwords se cargan una sola vez para todo el proceso.
STOP_WORDS = set(stopwords.words("english")) | set(stopwords.words("french"))
WORD_REGEX = r"\b\w+\b"
NUMBER_REGEX = r"[+-]?((\d+\.?\d*)|(\.\d+))"
logger = logging.getLogger("tokenizer")
PROGRESS_EVERY = 5000

class Tokenizer(Controller):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.partitions = int(os.getenv("PARTITIONS", "1"))
        self.q4_enabled = os.getenv("Q4_ENABLED", "1") != "0"
        mom_host = os.getenv("MOM_HOST", "localhost")

        # Una cola por particion para q3
        self.q3_queues = [
            MessageMiddlewareQueueRabbitMQ(mom_host, f"Q3_Words_{i}")
            for i in range(self.partitions)
        ]

        # Una cola por particion para q4, solo si q4 esta habilitado.
        self.q4_queues = (
            [
                MessageMiddlewareQueueRabbitMQ(mom_host, f"Q4_Words_{i}")
                for i in range(self.partitions)
            ]
            if self.q4_enabled
            else []
        )

        # Artículos enviados a cada cola y total de artículos del EOF
        self._counts = Counter()
        self._articles = Counter()
        self._eof_totals = {}

        self.group = GroupCoordinator(
            controller_type=CTRL_TOKENIZER,
            node_id=self.node_id,
            progress_batch_size=self.progress_batch_size,
            controller_count=self.controller_count,
            control_out=self.control_out,
            done_sender=self._send_done,
            origin_node=self.origin_node,
            next_msg_seq=self.next_msg_seq,
        )

        state_dir = os.getenv("STATE_DIR")
        self.store = StateStore(
            base_dir=state_dir,
            node_name=f"{self.controller_type}_{self.node_id}",
            compact_every_wal_writes=env.state_compact_every_wal_writes(),
        ) if state_dir else None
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
            for queue in self.q3_queues + self.q4_queues:
                if hasattr(queue, "enable_transactions"):
                    queue.enable_transactions()

        logger.info(
            "START node=%s/%s partitions=%s q4=%s persistence=%s",
            self.node_id,
            self.controller_count,
            self.partitions,
            self.q4_enabled,
            self.store is not None,
        )

    def _counts_for(self, client_id, scope):
        return [
            self._counts[(client_id, scope, index)]
            for index in range(self.partitions)
        ]

    def snapshot_client(self, client_id):
        with self._lock:
            return {
                "q3_counts": self._counts_for(client_id, "q3"),
                "q4_counts": self._counts_for(client_id, "q4"),
                "articles": self._articles[client_id],
                "group": self.group.snapshot_state(client_id),
                "dedup": self.deduplicate.snapshot_client(client_id),
                "group_dedup": self.group.deduplicate.snapshot_client(client_id),
            }

    def restore_client(self, client_id, state):
        if not state:
            return

        with self._lock:
            q3_counts = state.get("q3_counts", [])
            q4_counts = state.get("q4_counts", [])
            for index in range(self.partitions):
                self._counts[(client_id, "q3", index)] = (
                    q3_counts[index] if index < len(q3_counts) else 0
                )
                self._counts[(client_id, "q4", index)] = (
                    q4_counts[index] if index < len(q4_counts) else 0
                )
            self._articles[client_id] = state.get("articles", 0)
            group_state = state.get("group")
            self.group.restore_state(client_id, group_state)
            if group_state and group_state.get("total") is not None:
                self._eof_totals[client_id] = group_state["total"]
            self.deduplicate.restore_client(client_id, state.get("dedup"))
            self.group.deduplicate.restore_client(
                client_id, state.get("group_dedup")
            )

    def _clear_client_state(self, client_id):
        for index in range(self.partitions):
            self._counts.pop((client_id, "q3", index), None)
            self._counts.pop((client_id, "q4", index), None)
        self._articles.pop(client_id, None)
        self._eof_totals.pop(client_id, None)
        self.deduplicate.clear_client(client_id)
        self.group.deduplicate.clear_client(client_id)

    def _flush_outbound_locked(self):
        for queue in self.q3_queues + self.q4_queues:
            if hasattr(queue, "commit"):
                queue.commit()

    def flush_outbound(self):
        with self._lock:
            self._flush_outbound_locked()

    def _is_client_closed(self, client_id):
        if self.persistence is not None and self.persistence.is_closed(client_id):
            return True
        return self.group.is_closed(client_id)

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

    def _on_data(self, body, ack, nack):
        try:
            if body[0] >= CTRL_EOF:
                msg_type, client_id, message = control.deserialize(body)
                if self.persistence is None or not self.persistence.is_closed(client_id):
                    self.handle_control(msg_type, client_id, message, False)
            else:
                msg_type, client_id, origin_node, msg_seq, article = internal.deserialize(body)
                if msg_type != InternalType.ARTICLE:
                    raise ValueError(f"tipo interno inesperado: {msg_type}")

                if self.persistence is not None and self.persistence.is_closed(client_id):
                    if self.persistence.queue_ack(client_id, ack):
                        self.persistence.flush()
                    return

                if self.deduplicate.is_duplicate(client_id, origin_node, msg_seq):
                    if self.persistence is None:
                        ack()
                    else:
                        self.persistence.mark_dirty(client_id)
                        if self.persistence.queue_ack(client_id, ack):
                            self.persistence.flush()
                    return

                self.handle_article(client_id, article, origin_node, msg_seq)

            if self.persistence is None:
                ack()
            elif self.persistence.queue_ack(client_id, ack):
                self.persistence.flush()
        except Exception:
            nack()

    def _on_control(self, body, ack, nack):
        if self.persistence is None:
            super()._on_control(body, ack, nack)
            return

        try:
            msg_type, client_id, message = control.deserialize(body)
            if not self.persistence.is_closed(client_id):
                self.handle_control(msg_type, client_id, message, True)
            self.persistence.persist_dirty()
            self.persistence.persist_client(client_id)
            self.persistence.schedule_flush(self.in_mw)
            ack()
        except Exception:
            nack()

    def handle_article(self, client_id, article, input_origin=None, input_seq=None):
        # Estado protegido porque se lee desde un hilo y actualiza desde otro
        with self._lock:
            if self._is_client_closed(client_id):
                return

            if self.persistence is not None:
                self.persistence.mark_dirty(client_id)

            wordlist=[[] for _ in range(self.partitions)]

            # Dentro de un mismo abstract, cada palabra cuenta una sola vez (set)
            words = self._tokenize(article.abstract)
    
            for word in words:
                # La misma palabra tiene que ir siempre a la misma particion de salida
                index = zlib.crc32(word.encode("utf-8")) % self.partitions
                wordlist[index].append(word)

            # La salida conserva la identidad del articulo de entrada. Si el
            # articulo se reentrega, Q3/Q4 ven el mismo par origen/secuencia.
            out_origin = input_origin if input_origin is not None else self.origin_node
            out_seq = input_seq if input_seq is not None else self.next_msg_seq(client_id)

            # Se emite un mensaje por particion aunque la lista venga vacia:
            # Q3/Q4 necesitan contar el articulo, no solo sus palabras.
            for i in range(self.partitions):
                self._counts[(client_id, "q3", i)] += 1
                self.q3_queues[i].send(
                    internal.serialize_wordlist_q3_message(
                        client_id, out_origin, out_seq,
                        article.articleId, wordlist[i], article.inLanguage
                    )
                )

                if self.q4_enabled:
                    self._counts[(client_id, "q4", i)] += 1
                    self.q4_queues[i].send(
                        internal.serialize_wordlist_q4_message(
                            client_id, out_origin, out_seq,
                            article.articleId, article.docId, wordlist[i]
                            )
                        )
                    
            # El group cuenta los artículos procesados (EOF, PROGRESS, FLUSH).
            self.group.on_processed(client_id)

            self._articles[client_id] += 1
            if self._articles[client_id] % PROGRESS_EVERY == 0:
                logger.info(
                    "PROGRESS client=%s node=%s articles=%s q3/q4=%s",
                    client_id,
                    self.node_id,
                    self._articles[client_id],
                    [
                        self._counts[(client_id, "q3", index)]
                        for index in range(self.partitions)
                    ],
                )

    def handle_control(self, msg_type, client_id, message, from_control):
        with self._lock:
            if self._is_client_closed(client_id):
                return
            if msg_type == CTRL_EOF:
                self._eof_totals[client_id] = message.get("total", 0)
            if self.persistence is not None:
                self.persistence.mark_dirty(client_id)
            self.group.on_control(msg_type, client_id, message, from_control)

    def _send_done(self, client_id, _quantity):
        logger.info(
            "DONE client=%s node=%s q3=%s q4=%s",
            client_id,
            self.node_id,
            [
                self._counts[(client_id, "q3", index)]
                for index in range(self.partitions)
            ],
            [
                self._counts[(client_id, "q4", index)]
                for index in range(self.partitions)
            ]
            if self.q4_enabled
            else [],
        )

        total_articles = self._eof_totals.get(client_id, self._articles[client_id])

        # Q3/Q4 cierran por cantidad de artículos. El EOF viaja por cada
        # cola de partición y el DONE solo marca qué tokenizer terminó.
        for index, queue in enumerate(self.q3_queues):
            msg_seq = self.next_msg_seq(client_id)
            queue.send(
                control.serialize_eof(
                    client_id,
                    self.origin_node,
                    msg_seq,
                    total_articles,
                )
            )
            msg_seq = self.next_msg_seq(client_id)
            queue.send(
                control.serialize_done(
                    client_id,
                    self.origin_node,
                    msg_seq,
                    CTRL_TOKENIZER,
                    self.node_id,
                    self._counts[(client_id, "q3", index)],
                )
            )

        for index, queue in enumerate(self.q4_queues):
            msg_seq = self.next_msg_seq(client_id)
            queue.send(
                control.serialize_eof(
                    client_id,
                    self.origin_node,
                    msg_seq,
                    total_articles,
                )
            )
            msg_seq = self.next_msg_seq(client_id)
            queue.send(
                control.serialize_done(
                    client_id,
                    self.origin_node,
                    msg_seq,
                    CTRL_TOKENIZER,
                    self.node_id,
                    self._counts[(client_id, "q4", index)],
                )
            )

        self._flush_outbound_locked()
        if self.persistence is not None:
            self.persistence.close_client(client_id)
        self._clear_client_state(client_id)

    # Misma logica que el notebook / analyzer. Retorna un set (palabras unicas) por cada abstract recibido
    @staticmethod
    def _tokenize(abstract):
        if not isinstance(abstract, str):
            return set()

        words = re.findall(WORD_REGEX, abstract.lower())
        return {
            word
            for word in words
            if word not in STOP_WORDS and not re.fullmatch(NUMBER_REGEX, word)
        } #set

    def stop(self):
        super().stop()
        for queue in self.q3_queues + self.q4_queues:
            try:
                queue.close()
            except Exception:
                pass
