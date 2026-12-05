"""Persistencia de estado por cliente para controllers."""

import threading


class PersistenceFlow:
    def __init__(
        self,
        owner,
        store,
        ack_batch_size=50,
        reserve_step=200,
    ):
        if store is None:
            raise ValueError("PersistenceFlow necesita un StateStore")

        self.owner = owner
        self.store = store
        self.ack_batch_size = max(1, ack_batch_size)
        self.reserve_step = max(1, reserve_step)
        self._lock = threading.Lock()
        self._persist_lock = threading.RLock()
        self._pending_acks = []
        self._dirty_clients = set()
        self._closed_clients = set()
        self._reserved_seqs = {}
        self._use_deltas = (
            callable(getattr(owner, "pop_delta", None))
            and callable(getattr(owner, "apply_delta", None))
        )
        self._flush_outbound = getattr(owner, "flush_outbound", None)
        self._restore()

    def is_closed(self, client_id):
        with self._lock:
            return client_id in self._closed_clients

    def mark_dirty(self, client_id):
        with self._lock:
            self._dirty_clients.add(client_id)

    def queue_ack(self, client_id, ack):
        with self._lock:
            self._pending_acks.append(ack)
            return (
                client_id in self._closed_clients
                or len(self._pending_acks) >= self.ack_batch_size
            )

    def _flush_outbound_if_needed(self):
        if callable(self._flush_outbound):
            self._flush_outbound()

    def flush(self):
        with self._persist_lock:
            self._flush_outbound_if_needed()
            self._persist_dirty()
            with self._lock:
                acks = list(self._pending_acks)
                self._pending_acks.clear()

        for ack in acks:
            ack()

    def _ack_pending(self):
        with self._lock:
            acks = list(self._pending_acks)
            self._pending_acks.clear()

        for ack in acks:
            ack()

    def schedule_flush(self, middleware):
        with self._lock:
            if not self._pending_acks:
                return

        conn = getattr(middleware, "connection", None)
        if conn is not None and getattr(conn, "is_open", False):
            try:
                conn.add_callback_threadsafe(self.flush)
            except Exception:
                pass

    def persist_client(self, client_id):
        with self._persist_lock:
            self._flush_outbound_if_needed()
            self._persist_client(client_id)

    def persist_dirty(self):
        with self._persist_lock:
            self._flush_outbound_if_needed()
            self._persist_dirty()

    def close_client(self, client_id):
        with self._lock:
            if client_id not in self._closed_clients:
                self._dirty_clients.discard(client_id)
                self._closed_clients.add(client_id)
                self._reserved_seqs.pop(client_id, None)
                self._persist_global_locked()
                self.store.clear(f"client_{client_id}")

        self._ack_pending()

    def reserve_sequence(self, client_id, seq):
        with self._lock:
            reserved = self._reserved_seqs.get(client_id, 0)
            if seq <= reserved:
                return

            step = self.reserve_step
            new_reserved = ((seq // step) + 1) * step
            self._reserved_seqs[client_id] = new_reserved
            self._persist_global_locked()

    def reserved_sequences(self):
        with self._lock:
            return dict(self._reserved_seqs)

    def close(self):
        try:
            self.flush()
        finally:
            self.store.close()

    def _restore(self):
        snapshot, deltas, _ = self.store.load("global")
        latest = deltas[-1] if deltas else snapshot

        if latest:
            self._closed_clients = set(latest.get("closed_clients", ()))
            self._reserved_seqs = dict(latest.get("reserved_seqs", {}))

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

            snapshot, deltas, _ = self.store.load(scope)
            if self._use_deltas:
                if snapshot is not None:
                    self.owner.restore_client(client_id, snapshot)
                for delta in deltas:
                    self.owner.apply_delta(client_id, delta)
            else:
                latest = deltas[-1] if deltas else snapshot
                if latest is not None:
                    self.owner.restore_client(client_id, latest)

    def _persist_client(self, client_id):
        with self._lock:
            if client_id in self._closed_clients:
                self._dirty_clients.discard(client_id)
                return
            self._dirty_clients.discard(client_id)

        scope = f"client_{client_id}"
        if self._use_deltas:
            delta = self.owner.pop_delta(client_id)
            if delta is None:
                return
            checkpoint = self.store.append_wal(scope, delta)
            if self.store.should_compact(scope):
                full_state = self.owner.snapshot_client(client_id)
                if full_state is not None:
                    self.store.save_snapshot(scope, full_state, checkpoint_id=checkpoint)
        else:
            state = self.owner.snapshot_client(client_id)
            if state is None:
                return
            checkpoint = self.store.append_wal(scope, state)
            if self.store.should_compact(scope):
                self.store.save_snapshot(scope, state, checkpoint_id=checkpoint)

        with self._lock:
            if client_id in self._closed_clients:
                self.store.clear(scope)

    def _persist_dirty(self):
        with self._lock:
            clients = list(self._dirty_clients)

        for client_id in clients:
            self._persist_client(client_id)

    def _persist_global_locked(self):
        state = {
            "closed_clients": set(self._closed_clients),
            "reserved_seqs": dict(self._reserved_seqs),
        }
        checkpoint = self.store.append_wal("global", state)
        if self.store.should_compact("global"):
            self.store.save_snapshot("global", state, checkpoint_id=checkpoint)
