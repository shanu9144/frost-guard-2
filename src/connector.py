"""Custom Kafka connector: consume telemetry, publish incidents, manage offsets.

Design notes
------------
* Delivery semantics are **at-least-once**. Offsets are committed manually
  *after* an event has been fully processed, or after it has been safely routed
  to the dead-letter topic. Auto-commit is therefore disabled by default
  (``KAFKA_ENABLE_AUTO_COMMIT=false``).
* Duplicate redelivery is absorbed by the processor's duplicate-suppression
  window keyed on ``event_id``.
* Producer sends are retried with exponential backoff, capped at
  ``RETRY_MAX_DELAY_SECONDS``. Records that still cannot be published are
  logged and counted rather than crashing the loop.
* SASL defaults to ``SASL_PLAINTEXT`` / ``SCRAM-SHA-512``; credentials come
  from the environment only.
* Kafka resources are only created/touched when the caller supplies a verified
  broker and topic prefix. ``verify_broker_and_topics`` is a deliberate gate:
  the pipeline refuses to start against unverified resources.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Callable, List, Optional

logger = logging.getLogger(__name__)

try:  # pragma: no cover - import guard so unit tests run without the client
    from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
    from confluent_kafka.admin import AdminClient

    KAFKA_AVAILABLE = True
except ImportError:  # pragma: no cover
    Consumer = Producer = AdminClient = None  # type: ignore[assignment]
    KafkaError = KafkaException = None  # type: ignore[assignment]
    KAFKA_AVAILABLE = False


def build_common_config(settings) -> dict:  # noqa: ANN001
    """Build the shared client configuration from resolved settings."""

    config = {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": settings.kafka_client_id,
        "security.protocol": settings.kafka_security_protocol,
    }
    if settings.sasl_enabled:
        config.update(
            {
                "sasl.mechanism": settings.kafka_sasl_mechanism,
                "sasl.username": settings.kafka_sasl_username,
                "sasl.password": settings.kafka_sasl_password,
            }
        )
    return config


def build_consumer_config(settings) -> dict:  # noqa: ANN001
    config = build_common_config(settings)
    config.update(
        {
            "group.id": settings.kafka_consumer_group_id,
            "auto.offset.reset": settings.kafka_auto_offset_reset,
            "enable.auto.commit": settings.kafka_enable_auto_commit,
            "enable.partition.eof": False,
        }
    )
    return config


def build_producer_config(settings) -> dict:  # noqa: ANN001
    config = build_common_config(settings)
    config.update({"acks": "all", "enable.idempotence": True})
    return config


def verify_broker_and_topics(settings, timeout_seconds: float = 10.0) -> bool:
    """Gate: confirm the broker is reachable and the assigned topics exist.

    Returns ``True`` only when the broker answers a metadata request and every
    required topic is present. The pipeline must not create Kafka resources
    until this returns ``True``.
    """

    if not KAFKA_AVAILABLE:
        logger.error("confluent-kafka is not installed; cannot verify broker")
        return False

    required = {
        settings.kafka_input_topic,
        settings.kafka_incident_topic,
        settings.kafka_status_topic,
        settings.kafka_dlq_topic,
    }

    admin = AdminClient(build_common_config(settings))
    try:
        metadata = admin.list_topics(timeout=timeout_seconds)
    except Exception as exc:  # noqa: BLE001 - surface any client error
        logger.error("broker verification failed: %s", exc)
        return False

    available = set(metadata.topics.keys())
    missing = sorted(required - available)
    if missing:
        logger.error("assigned topics missing on broker: %s", ", ".join(missing))
        return False

    logger.info(
        "broker verified; topics present: %s", ", ".join(sorted(required))
    )
    return True


class RetryPolicy:
    """Exponential backoff with a hard cap."""

    def __init__(self, max_retries: int, base_delay: float, max_delay: float) -> None:
        self.max_retries = max(1, int(max_retries))
        self.base_delay = max(0.0, float(base_delay))
        self.max_delay = max(self.base_delay, float(max_delay))

    def delay_for(self, attempt: int) -> float:
        """Delay before retry ``attempt`` (1-based)."""

        return min(self.base_delay * (2 ** (attempt - 1)), self.max_delay)

    def run(self, operation: Callable[[], None], description: str = "operation") -> bool:
        """Run ``operation`` with retries. Returns True on eventual success."""

        last_error: Optional[Exception] = None
        for attempt in range(1, self.max_retries + 1):
            try:
                operation()
                return True
            except Exception as exc:  # noqa: BLE001 - retry any client error
                last_error = exc
                if attempt >= self.max_retries:
                    break
                delay = self.delay_for(attempt)
                logger.warning(
                    "%s failed (attempt %d/%d): %s; retrying in %.2fs",
                    description,
                    attempt,
                    self.max_retries,
                    exc,
                    delay,
                )
                time.sleep(delay)
        logger.error("%s failed after %d attempts: %s", description, self.max_retries, last_error)
        return False


class KafkaConnector:
    """Thin wrapper around a confluent-kafka consumer and producer.

    Publishing is **delivery-confirmed**: :meth:`publish` only returns ``True``
    once the broker acknowledges the record (via the producer delivery report).
    Callers must not commit the source offset until ``publish`` returns ``True``;
    on ``False`` they roll back the pending duplicate suppression so the record
    is reprocessed rather than skipped.
    """

    def __init__(self, settings) -> None:  # noqa: ANN001
        if not KAFKA_AVAILABLE:
            raise RuntimeError(
                "confluent-kafka is required to run the connector. "
                "Install it with: pip install confluent-kafka"
            )
        self._settings = settings
        self._consumer = Consumer(build_consumer_config(settings))
        self._producer = Producer(build_producer_config(settings))
        self._retry = RetryPolicy(
            settings.max_retries,
            settings.retry_base_delay_seconds,
            settings.retry_max_delay_seconds,
        )

    def subscribe(self) -> None:
        self._consumer.subscribe([self._settings.kafka_input_topic])

    def poll(self, timeout_seconds: float = 1.0):
        """Poll for the next message, or ``None`` when idle."""

        return self._consumer.poll(timeout=timeout_seconds)

    def publish(self, topic: str, payload: dict, key: Optional[str] = None) -> bool:
        """Publish ``payload`` to ``topic`` with retry + backoff.

        Returns ``True`` only when the broker's delivery report confirms the
        record was acknowledged. The delivery report is collected via a
        ``flush`` after ``produce``; a nonzero ``flush`` remainder or a delivery
        error means the record was *not* confirmed and the call returns ``False``.
        """

        body = json.dumps(payload, default=str).encode("utf-8")
        confirmed = {"ok": False, "error": None}

        def _on_delivery(err, _msg) -> None:  # noqa: ANN001 - confluent callback
            if err is not None:
                confirmed["ok"] = False
                confirmed["error"] = err
                logger.error("delivery report error for topic=%s: %s", topic, err)
            else:
                confirmed["ok"] = True

        def _send() -> None:
            confirmed["ok"] = False
            confirmed["error"] = None
            self._producer.produce(topic, value=body, key=key, on_delivery=_on_delivery)
            remaining = self._producer.flush(timeout=10.0)
            if remaining:
                raise RuntimeError(f"{remaining} message(s) still in producer queue")
            if not confirmed["ok"]:
                raise RuntimeError(
                    f"delivery not confirmed for topic={topic}: {confirmed['error']}"
                )

        return self._retry.run(_send, description=f"publish to {topic}")

    def publish_incident(self, incident_payload: dict, key: Optional[str] = None) -> bool:
        return self.publish(self._settings.kafka_incident_topic, incident_payload, key)

    def publish_status(self, status_payload: dict, key: Optional[str] = None) -> bool:
        return self.publish(self._settings.kafka_status_topic, status_payload, key)

    def publish_dlq(self, dlq_payload: dict, key: Optional[str] = None) -> bool:
        return self.publish(self._settings.kafka_dlq_topic, dlq_payload, key)

    def commit(self, message) -> None:  # noqa: ANN001
        """Commit the offset for a processed message (at-least-once).

        Only call this *after* every output for the message has been
        delivery-confirmed.
        """

        try:
            self._consumer.commit(message=message, asynchronous=False)
        except Exception as exc:  # noqa: BLE001
            logger.error("offset commit failed: %s", exc)

    def close(self) -> None:
        """Flush the producer and close the consumer. Safe to call twice."""

        try:
            self._producer.flush(timeout=10.0)
        except Exception as exc:  # noqa: BLE001
            logger.warning("producer flush on shutdown failed: %s", exc)
        try:
            self._consumer.close()
        except Exception as exc:  # noqa: BLE001
            logger.warning("consumer close failed: %s", exc)
