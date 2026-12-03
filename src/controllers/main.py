"""Entry point genérico de controllers (CONTROLLER_TYPE)."""
import importlib
import logging
import os
import signal
import sys

from common.health.heartbeat_sender import HeartbeatSender
from common.middleware.middleware_rabbitmq import (
    MessageMiddlewareExchangeRabbitMQ,
    MessageMiddlewareQueueRabbitMQ,
)

REGISTRY = {
    "q1_controller": ("controllers.q1_controller", "Q1Controller"),
    "q2_filter": ("controllers.q2_filter", "Q2Filter"),
    "image_downloader": ("controllers.image_downloader", "ImageDownloader"),
    "tokenizer": ("controllers.tokenizer", "Tokenizer"),
    "q3_reduce": ("controllers.q3_reduce", "Q3Reduce"),
    "q3_join": ("controllers.q3_join", "Q3Join"),
    "q4_counter": ("controllers.q4_counter", "Q4Counter"),
    "q4_join": ("controllers.q4_join", "Q4Join"),
    "q5_counter": ("controllers.q5_counter", "Q5Counter"),
    "q5_accumulator": ("controllers.q5_accumulator", "Q5Accumulator"),
    "q5_average_n_filter": ("controllers.q5_average_n_filter", "Q5AverageNFilter"),
}


def build(controller_type):
    try:
        module_name, class_name = REGISTRY[controller_type]
    except KeyError:
        raise SystemExit(f"CONTROLLER_TYPE inválido: {controller_type!r}")

    module = importlib.import_module(module_name)
    controller_class = getattr(module, class_name)

    mom_host = os.getenv("MOM_HOST", "localhost")
    in_queue = os.getenv("IN_QUEUE")
    out_queue = os.getenv("OUT_QUEUE")
    control_exchange = os.getenv("CONTROL_EXCHANGE")
    control_key = os.getenv("CONTROL_KEY")

    in_mw = MessageMiddlewareQueueRabbitMQ(mom_host, in_queue) if in_queue else None
    out_mw = MessageMiddlewareQueueRabbitMQ(mom_host, out_queue) if out_queue else None

    node_id = int(os.getenv("NODE_ID", "0"))
    node_name = os.getenv("NODE_NAME") or f"{controller_type}_{node_id}"

    control_in = None
    control_out = None
    if control_exchange and control_key:
        control_in = MessageMiddlewareExchangeRabbitMQ(
            mom_host,
            control_exchange,
            [control_key],
            queue_name=f"control.{control_key}.{node_name}",
        )
        control_out = MessageMiddlewareExchangeRabbitMQ(
            mom_host, control_exchange, [control_key]
        )

    return controller_class(
        controller_type=controller_type,
        in_mw=in_mw,
        out_mw=out_mw,
        control_in=control_in,
        control_out=control_out,
        node_id=node_id,
        progress_batch_size=int(os.getenv("PROGRESS_BATCH_SIZE", "500")),
        controller_count=int(os.getenv("CONTROLLER_COUNT", "1")),
    )


def main():
    log_level = os.getenv("LOG_LEVEL", "INFO").upper()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    logging.getLogger("pika").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)

    for name in (
        "q1",
        "tokenizer",
        "q3_reduce",
        "q3_join",
        "q4_counter",
        "q4_join",
        "q5_counter",
        "q5_accumulator",
        "q5_average_n_filter",
        "Q2Filter",
        "Q4Counter",
        "Q4Join",
        "persistence",
    ):
        logging.getLogger(name).setLevel(log_level)

    controller_type = os.getenv("CONTROLLER_TYPE")
    if not controller_type:
        raise SystemExit("Falta CONTROLLER_TYPE")
    controller = build(controller_type)

    def on_signal(signum, frame):
        controller.stop()

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    heartbeat = HeartbeatSender.from_env()
    if heartbeat:
        heartbeat.start()

    controller.run()
    if heartbeat:
        heartbeat.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
