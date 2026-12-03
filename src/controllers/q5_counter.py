"""Q5 Counter: cuenta palabras únicas por abstract y rutea por fecha."""

import logging
import os
import re
from collections import Counter

from nltk.corpus import stopwords

from common.config import env
from common.middleware.group import GroupCoordinator
from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ
from common.protocol.constants import CTRL_EOF, CTRL_Q5_COUNTER, InternalType
from common.protocol.control import serializer as control
from common.protocol.internal import serializer as internal
from common.storage import StateStore
from common.storage.persistence_flow import PersistenceFlow
from controllers.base.controller import Controller

STOP_WORDS = set(stopwords.words("english")) | set(stopwords.words("french"))
WORD_REGEX = r"\b\w+\b"
NUMBER_REGEX = r"[+-]?((\d+\.?\d*)|(\.\d+))"

logger = logging.getLogger("q5_counter")
PROGRESS_EVERY = 5000


class Q5Counter(Controller):
    def __init__(self, *args, out_cand_mw=None, sum_queues=None, state_store=None, **kwargs):
        super().__init__(*args, **kwargs)

        if self.out_mw is None and sum_queues is None:
            raise ValueError("Q5 Counter necesita OUT_QUEUE o sum_queues")

        mom_host = os.getenv("MOM_HOST", "localhost")

        # Cola de salida para los pre-2021 particionados hacia Q5Accumulator_i
        self._own_queues = []
        if sum_queues is not None:
            self.sum_queues = list(sum_queues)
        else:
            acc_count = max(1, int(os.getenv("ACCUMULATOR_COUNT", "1")))
            if acc_count > 1:
                base = os.getenv("OUT_QUEUE", "Q5_Sum")
                self._own_queues = [
                    MessageMiddlewareQueueRabbitMQ(mom_host, f"{base}_{index}")
                    for index in range(acc_count)
                ]
                self.sum_queues = self._own_queues
            else:
                self.sum_queues = [self.out_mw]

        if not self.sum_queues:
            raise ValueError("Q5 Counter necesita al menos una cola en sum_queues")

        # Segunda cola de salida para los candidatos >=2021
        if out_cand_mw is None:
            cand_queue = os.getenv("OUT_CAND_QUEUE", "Q5_Candidates")
            out_cand_mw = MessageMiddlewareQueueRabbitMQ(mom_host, cand_queue)
        self.out_cand_mw = out_cand_mw

        # Contadores por cliente: ("sum", partition_idx) y ("cand")
        self._counts = Counter()
        self._seen = Counter()

        self.group = GroupCoordinator(
            controller_type=CTRL_Q5_COUNTER,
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
            for queue in [self.out_cand_mw, *self.sum_queues]:
                if queue is not None and hasattr(queue, "enable_transactions"):
                    queue.enable_transactions()

        logger.info(
            "START node=%s/%s accumulators=%s persistence=%s",
            self.node_id,
            self.controller_count,
            len(self.sum_queues),
            self.store is not None,
        )

    def snapshot_client(self, client_id):
        with self._lock:
            return {
                "seen": self._seen[client_id],
                "cand": self._counts[(client_id, "cand")],
                "sums": [
                    self._counts[(client_id, "sum", i)]
                    for i in range(len(self.sum_queues))
                ],
                "group": self.group.snapshot_state(client_id),
                "dedup": self.deduplicate.snapshot_client(client_id),
                "group_dedup": self.group.deduplicate.snapshot_client(client_id),
            }

    def restore_client(self, client_id, state):
        if not state:
            return

        with self._lock:
            self._seen[client_id] = state["seen"]
            self._counts[(client_id, "cand")] = state["cand"]
            for idx, value in enumerate(state["sums"]):
                if idx < len(self.sum_queues):
                    self._counts[(client_id, "sum", idx)] = value
            self.group.restore_state(client_id, state.get("group"))
            self.deduplicate.restore_client(client_id, state.get("dedup"))
            self.group.deduplicate.restore_client(
                client_id, state.get("group_dedup")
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

    def _flush_outbound_locked(self):
        for queue in [self.out_cand_mw, *self.sum_queues]:
            if queue is not None and hasattr(queue, "commit"):
                queue.commit()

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
                if not self._is_client_closed(client_id):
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
            if not self._is_client_closed(client_id):
                self.handle_control(msg_type, client_id, message, True)
            self.persistence.persist_dirty()
            self.persistence.persist_client(client_id)
            self.persistence.schedule_flush(self.in_mw)
            ack()
        except Exception:
            nack()

    def handle_article(self, client_id, article):
        with self._lock:
            if self._is_client_closed(client_id):
                return

            if self.persistence is not None:
                self.persistence.mark_dirty(client_id)

            self._seen[client_id] += 1

            # Sin fecha válida no se puede clasificar en <=2020 o >=2021.
            year = article.year
            if year is None:
                self.group.on_processed(client_id)
                return

            word_count = self._count_words(article.abstract)

            # Abstract vacío o solo stopwords/números no aporta al promedio ni es candidato.
            if word_count > 0:
                if year <= 2020:
                    bucket = article.docId % len(self.sum_queues)
                    msg_seq = self.next_msg_seq(client_id)
                    self.sum_queues[bucket].send(
                        internal.serialize_wordcount_sum(
                            client_id,
                            self.origin_node,
                            msg_seq,
                            article.articleId,
                            word_count,
                        )
                    )
                    self._counts[(client_id, "sum", bucket)] += 1
                else:
                    msg_seq = self.next_msg_seq(client_id)
                    self.out_cand_mw.send(
                        internal.serialize_wordcount_cand(
                            client_id,
                            self.origin_node,
                            msg_seq,
                            article.articleId,
                            word_count,
                            article.docId,
                            article.url,
                        )
                    )
                    self._counts[(client_id, "cand")] += 1

            self.group.on_processed(client_id)

            if self._seen[client_id] % PROGRESS_EVERY == 0:
                sum_total = sum(
                    self._counts[(client_id, "sum", i)]
                    for i in range(len(self.sum_queues))
                )
                logger.info(
                    "PROGRESS client=%s node=%s seen=%s sum=%s cand=%s",
                    client_id,
                    self.node_id,
                    self._seen[client_id],
                    sum_total,
                    self._counts[(client_id, "cand")],
                )

    def handle_control(self, msg_type, client_id, message, from_control):
        with self._lock:
            if self._is_client_closed(client_id):
                return
            if self.persistence is not None:
                self.persistence.mark_dirty(client_id)
            self.group.on_control(msg_type, client_id, message, from_control)

    def _send_done(self, client_id, _quantity):
        sum_qtys = [
            self._counts[(client_id, "sum", index)]
            for index in range(len(self.sum_queues))
        ]
        cand_qty = self._counts[(client_id, "cand")]

        logger.info(
            "DONE client=%s node=%s sum=%s cand=%s",
            client_id,
            self.node_id,
            sum_qtys,
            cand_qty,
        )

        # Un DONE por particion Q5_Sum_i con la cantidad enviada a esa particion.
        for index, queue in enumerate(self.sum_queues):
            msg_seq = self.next_msg_seq(client_id)
            queue.send(
                control.serialize_done(
                    client_id,
                    self.origin_node,
                    msg_seq,
                    CTRL_Q5_COUNTER,
                    self.node_id,
                    sum_qtys[index],
                )
            )

        # Un DONE para Q5_Cand
        cand_seq = self.next_msg_seq(client_id)
        self.out_cand_mw.send(
            control.serialize_done(
                client_id,
                self.origin_node,
                cand_seq,
                CTRL_Q5_COUNTER,
                self.node_id,
                cand_qty,
            )
        )

        self._flush_outbound_locked()
        self._cleanup_client(client_id)

    def _cleanup_client(self, client_id):
        if self.persistence is not None:
            self.persistence.close_client(client_id)
        self._seen.pop(client_id, None)
        self._counts.pop((client_id, "cand"), None)
        for index in range(len(self.sum_queues)):
            self._counts.pop((client_id, "sum", index), None)
        self.deduplicate.clear_client(client_id)

    @staticmethod
    def _count_words(abstract):
        if not isinstance(abstract, str):
            return 0

        words = re.findall(WORD_REGEX, abstract.lower())
        return len(
            {
                word
                for word in words
                if word not in STOP_WORDS and not re.fullmatch(NUMBER_REGEX, word)
            }
        )

    def stop(self):
        super().stop()
        for queue in [self.out_cand_mw, *self._own_queues]:
            try:
                queue.close()
            except Exception:
                pass
        if self.persistence is not None and self._control_thread is None:
            self.persistence.close()
