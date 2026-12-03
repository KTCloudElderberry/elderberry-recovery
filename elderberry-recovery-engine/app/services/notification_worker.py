"""Lightweight standalone notification worker.

This module is not started by FastAPI.
Run only after explicitly enabling notification delivery.
"""

import argparse
import logging
import os
import signal
import threading

from app.services.notification_dispatcher import (
    dispatch_one_notification,
)


LOGGER = logging.getLogger(__name__)
STOP_EVENT = threading.Event()


def request_shutdown(signum, frame):
    STOP_EVENT.set()


def run_worker(interval_seconds: float = 5.0) -> None:
    """Poll the outbox and dispatch one notification per iteration."""

    if interval_seconds < 1.0:
        raise ValueError("Polling interval must be at least 1 second")

    while not STOP_EVENT.is_set():
        try:
            result = dispatch_one_notification()

            if result == "SENT":
                LOGGER.info("Notification delivered")
            elif result == "FAILED":
                LOGGER.warning("Notification delivery failed")
            elif result != "EMPTY":
                LOGGER.error("Unexpected dispatcher result: %s", result)

        except Exception:
            LOGGER.exception("Notification worker iteration failed")

        STOP_EVENT.wait(interval_seconds)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--interval",
        type=float,
        default=5.0,
    )
    args = parser.parse_args()

    if os.environ.get("ELDERBERRY_NOTIFICATION_WORKER_ENABLED") != "true":
        raise SystemExit(
            "Worker disabled: set "
            "ELDERBERRY_NOTIFICATION_WORKER_ENABLED=true "
            "to enable delivery"
        )

    if args.interval < 1.0:
        parser.error("--interval must be at least 1 second")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)

    LOGGER.info("Notification worker started")

    try:
        run_worker(args.interval)
    finally:
        LOGGER.info("Notification worker stopped")


if __name__ == "__main__":
    main()
