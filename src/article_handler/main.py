"""Entry point del ArticleHandler."""
import logging
import os
import signal
import sys
import threading
from article_handler.egress_thread import EgressThread
from article_handler.ingest_thread import DEFAULT_MAX_WORKERS, IngestThread
from article_handler.session_manager import SessionManager
from common.health.heartbeat_sender import HeartbeatSender
from common.middleware.middleware_rabbitmq import MessageMiddlewareQueueRabbitMQ

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("main")

DEFAULT_QUEUES = ("Q1_Metadata", "Q2_Sections", "Q34_Abstract", "Q5_Abstract")


def main():
    logger.info("Iniciando servicio ArticleHandler (Gateway)...")
    host = os.getenv("SERVER_HOST", "0.0.0.0")
    port = int(os.getenv("SERVER_PORT", "5678"))
    mom_host = os.getenv("MOM_HOST", "localhost")
    expected_dones = int(os.getenv("CONTROLLERS_COUNT", "3"))
    max_workers = int(os.getenv("INGEST_MAX_WORKERS", str(DEFAULT_MAX_WORKERS)))
    stop = threading.Event()

    queues_env = os.getenv("DATA_QUEUES")
    if queues_env:
        target_queues = [q.strip() for q in queues_env.split(",") if q.strip()]
    else:
        target_queues = DEFAULT_QUEUES

    logger.info(f"Conectando a RabbitMQ en host='{mom_host}' para colas de ingesta: {target_queues}")

    data_queues = {
        name: MessageMiddlewareQueueRabbitMQ(mom_host, name) for name in target_queues
    }
    results = MessageMiddlewareQueueRabbitMQ(
        mom_host, os.getenv("RESULTS_QUEUE", "QueryResults")
    )

    sessions = SessionManager(expected_dones=expected_dones)

    ingest = IngestThread(host, port, sessions, data_queues, stop_event=stop, max_workers=max_workers)
    logger.info(f"Pool de threads con {max_workers} max workers")
    egress = EgressThread(results, sessions, stop_event=stop)

    def on_signal(signum, frame):
        logger.warning(f"Señal de apagado recibida ({signum}). Iniciando Graceful Shutdown...")
        stop.set()
        signal.signal(signal.SIGINT, on_signal)
        signal.signal(signal.SIGTERM, on_signal)

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    ingest.start()
    egress.start()

    heartbeat = HeartbeatSender.from_env()
    if heartbeat:
        heartbeat.start()

    try:
        ingest.join()
    finally:
        logger.info("Cerrando recursos y conexiones TCP/MOM...")
        if heartbeat:
            heartbeat.stop()
        stop.set()
        # dejar de aceptar clientes nuevos y cancelar los que esperan en la cola del pool
        ingest.stop()
        ingest.join()
        # cerrar sockets para desbloquear a los workers que están en recv()
        sessions.close_all()
        # esperar que los workers del pool terminen
        ingest.join_workers()
        egress.stop()
        egress.join()
        for queue in data_queues.values():
            queue.close()
        results.close()
        logger.info("ArticleHandler finalizado con éxito.")

    return 0


if __name__ == "__main__":
    sys.exit(main())