"""Entrypoint: run the Phase 1 streaming pipeline.

Behaviour
---------
* Loads and validates all configuration from the environment; exits non-zero
  with a clear message if anything required is missing.
* Verifies the broker connection and assigned topic prefix before touching any
  Kafka resource. It will NOT create topics or write to unverified resources.
* Runs a poll loop until SIGTERM/SIGINT, then stops accepting work, flushes the
  producer and closes the consumer before exiting.
* Emits a liveness/readiness signal via ``HEALTH_FILE_PATH`` (a file touch)
  suitable for a Kubernetes probe, and structured JSON logs on stdout.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import threading
import time
from typing import Optional

from .config import ConfigError, load_settings
from .connector import KafkaConnector, verify_broker_and_topics
from .processor import EventProcessor


class JsonLogFormatter(logging.Formatter):
    """Minimal structured JSON logging for container stdout."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "time": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(getattr(logging, level.upper(), logging.INFO))


class HealthSignal:
    """Touch-file based liveness signal for Kubernetes probes."""

    def __init__(self, path: str) -> None:
        self._path = path

    def ready(self) -> None:
        try:
            directory = os.path.dirname(self._path)
            if directory:
                os.makedirs(directory, exist_ok=True)
            with open(self._path, "w", encoding="utf-8") as handle:
                handle.write(str(time.time()))
        except OSError as exc:
            logging.getLogger(__name__).warning("could not write health file: %s", exc)

    def clear(self) -> None:
        try:
            if os.path.exists(self._path):
                os.remove(self._path)
        except OSError:  # pragma: no cover - best effort
            pass


class Pipeline:
    """Owns the consumer loop, the processor and graceful shutdown."""

    def __init__(self, settings, connector: KafkaConnector, processor: EventProcessor) -> None:  # noqa: ANN001
        self._settings = settings
        self._connector = connector
        self._processor = processor
        self._stop = threading.Event()
        self._health = HealthSignal(settings.health_file_path)

    def request_stop(self, *_: object) -> None:
        logging.getLogger(__name__).info("shutdown requested; draining")
        self._stop.set()

    def install_signal_handlers(self) -> None:
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)

    def run(self, poll_timeout: float = 1.0) -> None:
        logger = logging.getLogger(__name__)
        self._connector.subscribe()
        self._health.ready()
        logger.info(
            "pipeline started input=%s status=%s incidents=%s dlq=%s group=%s",
            self._settings.kafka_input_topic,
            self._settings.kafka_status_topic,
            self._settings.kafka_incident_topic,
            self._settings.kafka_dlq_topic,
            self._settings.kafka_consumer_group_id,
        )

        try:
            while not self._stop.is_set():
                message = self._connector.poll(timeout_seconds=poll_timeout)
                if message is None:
                    self._health.ready()
                    continue
                if message.error():
                    logger.error("consumer error: %s", message.error())
                    continue
                self._handle_message(message)
        finally:
            self._health.clear()
            self._connector.close()
            logger.info("pipeline stopped; snapshot=%s", self._processor.state.snapshot())

    def _handle_message(self, message) -> None:  # noqa: ANN001
        logger = logging.getLogger(__name__)
        raw = message.value()
        result = self._processor.process(raw)

        if not result.ok:
            key = self._message_key(message)
            dlq_ok = self._connector.publish_dlq(
                self._processor.dlq_payload(raw, result.error or "unknown error"), key=key
            )
            if dlq_ok:
                # The bad record is safely on the DLQ — commit so we don't loop.
                self._connector.commit(message)
            else:
                logger.error(
                    "DLQ publish not confirmed; leaving offset uncommitted for redelivery"
                )
            return

        if result.duplicate:
            # Already-processed record: nothing to publish, safe to commit.
            self._connector.commit(message)
            return

        # Publish every output and require *delivery confirmation* before the
        # offset is committed. If any publish is unconfirmed we roll back the
        # pending duplicate suppression so the record is reprocessed on
        # redelivery instead of being silently dropped.
        all_confirmed = True
        for incident in result.incidents:
            confirmed = self._connector.publish_incident(
                self._processor.incidents_payload(incident),
                key=incident.vehicle_id,
            )
            all_confirmed = all_confirmed and confirmed

        if result.status is not None:
            confirmed = self._connector.publish_status(
                self._processor.status_payload(result.status),
                key=result.event.vehicle_id,
            )
            all_confirmed = all_confirmed and confirmed

        if not all_confirmed:
            logger.error(
                "publish not confirmed for event_id=%s; releasing suppression and "
                "skipping commit so the record is redelivered",
                result.event.event_id,
            )
            self._processor.release(result.event)
            return

        # All outputs acknowledged: now it is safe to record the event as seen
        # and commit the offset.
        self._processor.confirm(result.event)
        self._connector.commit(message)

    @staticmethod
    def _message_key(message) -> Optional[str]:  # noqa: ANN001
        try:
            return message.key().decode("utf-8") if message.key() else None
        except Exception:  # noqa: BLE001 - key is best-effort
            return None


def main(argv: Optional[list] = None) -> int:
    configure_logging(os.environ.get("LOG_LEVEL", "INFO"))
    logger = logging.getLogger("main")

    try:
        settings = load_settings()
    except ConfigError as exc:
        logger.error("configuration error: %s", exc)
        return 2

    if not verify_broker_and_topics(settings):
        logger.error(
            "Refusing to start: broker connection and/or assigned topic prefix "
            "could not be verified. Kafka resources will not be created."
        )
        return 3

    try:
        connector = KafkaConnector(settings)
    except RuntimeError as exc:
        logger.error("%s", exc)
        return 4

    processor = EventProcessor(settings)
    pipeline = Pipeline(settings, connector, processor)
    pipeline.install_signal_handlers()
    pipeline.run()
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
