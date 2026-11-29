"""Configuración del watchdog (variables de entorno)."""
import os
from dataclasses import dataclass


def _csv(value):
    return [item.strip() for item in (value or "").replace("\n", ",").split(",") if item.strip()]


@dataclass(frozen=True)
class Config:
    wd_id: int
    wd_count: int
    mom_host: str
    monitored: list
    prefix: str
    heartbeat_interval: float
    node_timeout: float
    answer_timeout: float
    coordinator_timeout: float
    restart_cooldown: float
    startup_grace: float
    startup_delay: float
    check_interval: float
    status_interval: float
    docker_socket: str
    stop_timeout: int

    @classmethod
    def from_env(cls):
        env = os.getenv
        cfg = cls(
            wd_id=int(env("WATCHDOG_ID", "0")),
            wd_count=int(env("WATCHDOG_COUNT", "3")),
            mom_host=env("MOM_HOST", "localhost"),
            monitored=_csv(env("MONITORED_NODES")),
            prefix=env("WATCHDOG_PREFIX", "watchdog_"),
            heartbeat_interval=float(env("HEARTBEAT_INTERVAL", "2")),
            node_timeout=float(env("NODE_TIMEOUT", "10")),
            answer_timeout=float(env("ANSWER_TIMEOUT", "3")),
            coordinator_timeout=float(env("COORDINATOR_TIMEOUT", "8")),
            restart_cooldown=float(env("RESTART_COOLDOWN", "20")),
            startup_grace=float(env("STARTUP_GRACE", "30")),
            startup_delay=float(env("STARTUP_DELAY", "3")),
            check_interval=float(env("CHECK_INTERVAL", "1")),
            status_interval=float(env("STATUS_INTERVAL", "10")),
            docker_socket=env("DOCKER_SOCKET", "/var/run/docker.sock"),
            stop_timeout=int(env("RESTART_STOP_TIMEOUT", "2")),
        )
        if not 0 <= cfg.wd_id < cfg.wd_count:
            raise SystemExit(
                f"WATCHDOG_ID={cfg.wd_id} fuera de rango (WATCHDOG_COUNT={cfg.wd_count})"
            )
        return cfg

    @property
    def peer_ids(self):
        return [i for i in range(self.wd_count) if i != self.wd_id]

    def wd_name(self, wd_id):
        return f"{self.prefix}{wd_id}"

    @property
    def my_name(self):
        return self.wd_name(self.wd_id)

    def wd_id_of(self, name):
        if name.startswith(self.prefix):
            suffix = name[len(self.prefix):]
            if suffix.isdigit():
                return int(suffix)
        return None
