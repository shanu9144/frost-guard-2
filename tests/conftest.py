"""Shared pytest fixtures.

Every external dependency (Kafka broker, producer, consumer, filesystem paths)
is mocked here so the unit suite never requires a live broker or real
credentials.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Dict

import pytest

from src.config import Settings, load_settings

FIXTURES_DIR = Path(__file__).resolve().parent.parent / "fixtures"


# --------------------------------------------------------------------------- #
# Settings helpers
# --------------------------------------------------------------------------- #
def make_env(**overrides: Any) -> Dict[str, str]:
    """Build a complete, valid environment mapping for ``load_settings``.

    Any ``overrides`` replace the baseline value for that variable. Pass
    ``None`` as an override to *remove* a variable from the mapping.
    """

    base: Dict[str, str] = {
        "KAFKA_BOOTSTRAP_SERVERS": "broker.test:9092",
        "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
        "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
        "KAFKA_SASL_USERNAME": "svc-user",
        "KAFKA_SASL_PASSWORD": "svc-secret",
        "KAFKA_CONSUMER_GROUP_ID": "cargo-security-test",
        "KAFKA_AUTO_OFFSET_RESET": "earliest",
        "KAFKA_ENABLE_AUTO_COMMIT": "false",
        "KAFKA_INPUT_TOPIC": "telemetry.in",
        "KAFKA_INCIDENT_TOPIC": "incidents.out",
        "KAFKA_STATUS_TOPIC": "status.out",
        "KAFKA_DLQ_TOPIC": "telemetry.dlq",
        "KAFKA_CLIENT_ID": "cargo-security-pipeline",
        "HEALTH_FILE_PATH": "/tmp/cargo-health-test",
        "MAX_RETRIES": "5",
        "RETRY_BASE_DELAY_SECONDS": "0.5",
        "RETRY_MAX_DELAY_SECONDS": "30.0",
        "DUPLICATE_WINDOW_SIZE": "1000",
        "THERMAL_HIGH_THRESHOLD_C": "8.0",
        "THERMAL_CRITICAL_THRESHOLD_C": "12.0",
        "THERMAL_EXPOSURE_ALPHA": "0.01",
        "UNAUTHORIZED_MOVEMENT_GRACE_SECONDS": "60",
        "INCIDENT_RECOVERY_COOLDOWN_SECONDS": "120",
        "ALLOWED_GEOFENCE_IDS": "GF-DEPOT,GF-CORRIDOR,GF-DELIVERY-DOCK",
        "LOG_LEVEL": "INFO",
    }
    for key, value in overrides.items():
        if value is None:
            base.pop(key, None)
        else:
            base[key] = value
    return base


@pytest.fixture()
def settings() -> Settings:
    """A valid :class:`Settings` instance with sensible test defaults."""

    return load_settings(make_env())


@pytest.fixture()
def env_factory():
    """Return the ``make_env`` helper for tests that need custom environments."""

    return make_env


# --------------------------------------------------------------------------- #
# Fixtures on disk
# --------------------------------------------------------------------------- #
def load_fixture(name: str) -> Dict[str, Any]:
    with (FIXTURES_DIR / name).open("r", encoding="utf-8") as handle:
        return json.load(handle)


@pytest.fixture()
def fixture_loader():
    return load_fixture


# --------------------------------------------------------------------------- #
# Fake Kafka message
# --------------------------------------------------------------------------- #
class FakeMessage:
    """Minimal stand-in for a ``confluent_kafka.Message``."""

    def __init__(self, value: Any, key: Any = None, error: Any = None) -> None:
        self._value = value
        self._key = key
        self._error = error

    def value(self) -> Any:  # noqa: D401 - simple accessor
        return self._value

    def key(self) -> Any:  # noqa: D401 - simple accessor
        return self._key

    def error(self) -> Any:  # noqa: D401 - simple accessor
        return self._error


@pytest.fixture()
def fake_message_cls():
    return FakeMessage
