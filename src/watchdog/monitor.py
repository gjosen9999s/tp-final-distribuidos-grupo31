"""Seguimiento de heartbeats, detección de nodos caídos y cooldown de reinicios.

Todos los watchdogs mantienen este estado (reciben todos los heartbeats), pero
solo el líder lo consulta para decidir reinicios. Asi, cuando cambia el lider,
el nuevo ya tiene los timestamps al dia.
"""
import logging

logger = logging.getLogger("monitor")


class NodeMonitor:
    def __init__(self, node_timeout, restart_cooldown):
        self.node_timeout = node_timeout
        self.restart_cooldown = restart_cooldown
        self._last_seen = {}
        self._cooldown_until = {}
        self._seen_once = set()
        self._flagged = set()

    def seed(self, names, now, grace):
        """Registra nodos esperados SIN haberlos visto todavía.
        """
        for name in names:
            self._last_seen.setdefault(name, now + grace)

    def on_heartbeat(self, name, now):
        if name not in self._seen_once:
            self._seen_once.add(name)
            logger.info("[MONITOR] primer heartbeat de %s: nodo vivo", name)
        elif name in self._flagged:
            logger.info(
                "[MONITOR] %s volvió a latir (llevaba %.1fs sin heartbeat)",
                name, now - self._last_seen.get(name, now),
            )
        self._flagged.discard(name)
        self._last_seen[name] = now

    def touch(self, name, now):
        """Refresca el 'visto' sin tratarlo como heartbeat (p. ej. al aceptar un líder)."""
        if name in self._last_seen:
            self._last_seen[name] = max(self._last_seen[name], now)

    # --- consultas -------------------------------------------------------------

    def silence(self, name, now):
        last = self._last_seen.get(name)
        return None if last is None else now - last

    def in_cooldown(self, name, now):
        return now < self._cooldown_until.get(name, 0.0)

    def dead_nodes(self, now):
        """Nodos con silencio > timeout y fuera de cooldown."""
        dead = []
        for name, last in self._last_seen.items():
            if now - last <= self.node_timeout:
                continue
            if self.in_cooldown(name, now):
                logger.debug("[COOLDOWN] %s sigue en cooldown, no se reinicia aún", name)
                continue
            dead.append(name)
        return sorted(dead)

    def counts(self, now):
        """(vivos, total, nombres en cooldown)."""
        alive = sum(1 for last in self._last_seen.values() if now - last <= self.node_timeout)
        cooling = sorted(n for n in self._last_seen if self.in_cooldown(n, now))
        return alive, len(self._last_seen), cooling

    # --- cooldown --------------------------------------------------------------

    def start_cooldown(self, name, now):
        """Inicia (o extiende) el cooldown de `name`. Nunca lo acorta."""
        until = now + self.restart_cooldown
        if until > self._cooldown_until.get(name, 0.0):
            self._cooldown_until[name] = until

    def mark_down(self, name):
        self._flagged.add(name)
