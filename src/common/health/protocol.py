"""Protocolo de salud y coordinación de watchdogs

Todo viaja por un exchange llamado watchdog. 
Cada watchdog se suscribe con tres routing keys:

    health   heartbeats de todos los nodos (y de los demás watchdogs)
    wd.<id>  mensajes de elección dirigidos a ese watchdog
    wd.all   broadcast entre watchdogs (COORDINATOR, RESTARTING)
"""
import json

EXCHANGE = "watchdog"

KEY_HEALTH = "health"
KEY_ALL = "wd.all"

# Tipos de mensaje - campo "t"
HEARTBEAT = "hb"
ELECTION = "election"
ANSWER = "answer"
COORDINATOR = "coord"
RESTARTING = "restarting"


def key_for(watchdog_id):
    return f"wd.{watchdog_id}"


def encode(msg):
    """dict -> bytes (JSON compacto)."""
    return json.dumps(msg, separators=(",", ":")).encode()


def decode(body):
    """bytes -> dict."""
    return json.loads(body)
