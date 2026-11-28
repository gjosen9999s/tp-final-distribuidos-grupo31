"""
Cliente mínimo de la API para reiniciar contenedores
"""
import http.client
import logging
import socket
from urllib.parse import quote

logger = logging.getLogger("docker")


class _HTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path, timeout):
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


class DockerClient:
    def __init__(self, socket_path="/var/run/docker.sock"):
        self.socket_path = socket_path

    def restart(self, container_name, stop_timeout=2):
        path = f"/containers/{quote(container_name)}/restart?t={int(stop_timeout)}"
        conn = _HTTPConnection(self.socket_path, timeout=stop_timeout + 60)
        try:
            conn.request("POST", path)
            response = conn.getresponse()
            body = response.read().decode(errors="replace").strip()
            if response.status == 204:
                return True, "204 No Content"
            return False, f"HTTP {response.status} {body}"
        except OSError as exc:
            return False, f"error de socket ({exc})"
        finally:
            conn.close()
