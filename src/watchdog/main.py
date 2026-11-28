"""Entry point del watchdog."""
import logging
import os
import signal
import sys

from watchdog.config import Config
from watchdog.watchdog import Watchdog


def main():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        stream=sys.stdout,
    )
    logging.getLogger("pika").setLevel(logging.WARNING)

    watchdog = Watchdog(Config.from_env())

    def on_signal(signum, frame):
        watchdog.stop()

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    watchdog.run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
