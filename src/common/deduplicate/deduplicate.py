import threading

class DeduplicateWindow:
    def __init__(self, window_size=1000):
        if window_size < 1:
            raise ValueError("window_size tiene que ser mayor a cero")

        self.window_size = window_size
        self.states = {}
        self._deltas = {}
        self.lock = threading.Lock()

    def is_duplicate(self, client_id, origin_node, msg_seq):
        
        with self.lock:
            key = (client_id, origin_node)
            state = self.states.get(key)

            if state is None:
                self.states[key] = {
                    "highest": msg_seq,
                    "seen": {msg_seq},
                }
                self._record_delta_locked(client_id, origin_node, msg_seq)
                return False

            highest = state["highest"]

            if msg_seq > highest:
                state["highest"] = msg_seq
                state["seen"].add(msg_seq)
                if len(state["seen"]) >= self.window_size * 2:
                    self.clean_state(state)
                self._record_delta_locked(client_id, origin_node, msg_seq)
                return False

            if msg_seq <= highest - self.window_size:
                return True

            if msg_seq in state["seen"]:
                return True

            state["seen"].add(msg_seq)
            self._record_delta_locked(client_id, origin_node, msg_seq)
            return False

    def _record_delta_locked(self, client_id, origin_node, msg_seq):
        client_delta = self._deltas.setdefault(client_id, {})
        client_delta.setdefault(origin_node, []).append(msg_seq)

    def clean_state(self, state):
        
        minimum = state["highest"] - self.window_size
        nuevos = set()

        for numero in state["seen"]:
            if numero > minimum:
                nuevos.add(numero)

        state["seen"] = nuevos

    def clear_client(self, client_id):
        
        with self.lock:
            self._deltas.pop(client_id, None)
            keys = []

            for key in self.states:
                if key[0] == client_id:
                    keys.append(key)

            for key in keys:
                self.states.pop(key, None)

    def snapshot_client(self, client_id):
        with self.lock:
            snapshot = {}

            for key, state in self.states.items():
                if key[0] == client_id:
                    snapshot[key[1]] = {
                        "highest": state["highest"],
                        "seen": set(state["seen"]),
                    }

            return snapshot

    def pop_delta_client(self, client_id):
        with self.lock:
            return self._deltas.pop(client_id, {})

    def apply_delta_client(self, client_id, delta):
        if not delta:
            return

        with self.lock:
            for origin_node, seqs in delta.items():
                if isinstance(seqs, dict):
                    self.states[(client_id, origin_node)] = {
                        "highest": seqs["highest"],
                        "seen": set(seqs["seen"]),
                    }
                    continue

                key = (client_id, origin_node)
                state = self.states.get(key)
                for msg_seq in seqs:
                    if state is None:
                        state = {"highest": msg_seq, "seen": {msg_seq}}
                        self.states[key] = state
                    elif msg_seq > state["highest"]:
                        state["highest"] = msg_seq
                        state["seen"].add(msg_seq)
                        if len(state["seen"]) >= self.window_size * 2:
                            self.clean_state(state)
                    elif msg_seq > state["highest"] - self.window_size:
                        state["seen"].add(msg_seq)

    def restore_client(self, client_id, snapshot):
        if not snapshot:
            return

        with self.lock:
            self._deltas.pop(client_id, None)
            for origin_node, state in snapshot.items():
                self.states[(client_id, origin_node)] = {
                    "highest": state["highest"],
                    "seen": set(state["seen"]),
                }