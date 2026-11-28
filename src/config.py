"""Environment-variable driven configuration with fail-fast validation.

All configuration is sourced from the environment (Kubernetes/container
friendly). No broker addresses, credentials or topic names are hardcoded.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional


class ConfigError(RuntimeError):
    """Raised when required configuration is missing or invalid."""


_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


def _require(name: str, env: Dict[str, str]) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ConfigError(f"Missing required environment variable: {name}")
    return value


def _as_int(name: str, env: Dict[str, str], default: Optional[int] = None) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        if default is None:
            raise ConfigError(f"Missing required environment variable: {name}")
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"Environment variable {name} must be an integer, got {raw!r}") from exc


def _as_float(name: str, env: Dict[str, str], default: Optional[float] = None) -> float:
    raw = env.get(name, "").strip()
    if not raw:
        if default is None:
            raise ConfigError(f"Missing required environment variable: {name}")
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"Environment variable {name} must be a float, got {raw!r}") from exc


def _as_bool(name: str, env: Dict[str, str], default: bool = False) -> bool:
    raw = env.get(name, "").strip().lower()
    if not raw:
        return default
    if raw in _TRUE:
        return True
    if raw in _FALSE:
        return False
    raise ConfigError(f"Environment variable {name} must be a boolean, got {raw!r}")


def _as_list(name: str, env: Dict[str, str]) -> List[str]:
    raw = env.get(name, "").strip()
    if not raw:
        return []
    return [item.strip() for item in raw.split(",") if item.strip()]


@dataclass(frozen=True)
class Settings:
    """Resolved runtime settings."""

    kafka_bootstrap_servers: str
    kafka_security_protocol: str
    kafka_sasl_mechanism: str
    kafka_sasl_username: Optional[str]
    kafka_sasl_password: Optional[str]
    kafka_consumer_group_id: str
    kafka_auto_offset_reset: str
    kafka_enable_auto_commit: bool
    kafka_input_topic: str
    kafka_incident_topic: str
    kafka_status_topic: str
    kafka_dlq_topic: str
    kafka_client_id: str
    health_file_path: str
    max_retries: int
    retry_base_delay_seconds: float
    retry_max_delay_seconds: float
    duplicate_window_size: int
    thermal_high_threshold_c: float
    thermal_critical_threshold_c: float
    thermal_exposure_alpha: float
    unauthorized_movement_grace_seconds: int
    incident_recovery_cooldown_seconds: int
    shipment_key_field: str = "shipment_id"
    allowed_geofence_ids: List[str] = field(default_factory=list)

    @property
    def sasl_enabled(self) -> bool:
        return self.kafka_security_protocol.upper().startswith("SASL")


def load_settings(env: Optional[Dict[str, str]] = None) -> Settings:
    """Build a :class:`Settings` from ``env`` (defaults to ``os.environ``).

    Raises :class:`ConfigError` listing *all* missing/invalid values at once so
    a misconfigured pod fails fast with actionable output.
    """

    source: Dict[str, str] = dict(os.environ if env is None else env)
    errors: List[str] = []

    def grab(fn, name, *args):  # noqa: ANN001 - tiny internal helper
        try:
            return fn(name, source, *args)
        except ConfigError as exc:
            errors.append(str(exc))
            return None

    settings = Settings(
        kafka_bootstrap_servers=grab(_require, "KAFKA_BOOTSTRAP_SERVERS"),
        kafka_security_protocol=source.get("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT").strip()
        or "SASL_PLAINTEXT",
        kafka_sasl_mechanism=source.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512").strip()
        or "SCRAM-SHA-512",
        kafka_sasl_username=source.get("KAFKA_SASL_USERNAME", "").strip() or None,
        kafka_sasl_password=source.get("KAFKA_SASL_PASSWORD", "").strip() or None,
        kafka_consumer_group_id=grab(_require, "KAFKA_CONSUMER_GROUP_ID"),
        kafka_auto_offset_reset=source.get("KAFKA_AUTO_OFFSET_RESET", "earliest").strip()
        or "earliest",
        kafka_enable_auto_commit=grab(_as_bool, "KAFKA_ENABLE_AUTO_COMMIT", False),
        kafka_input_topic=grab(_require, "KAFKA_INPUT_TOPIC"),
        kafka_incident_topic=grab(_require, "KAFKA_INCIDENT_TOPIC"),
        kafka_status_topic=grab(_require, "KAFKA_STATUS_TOPIC"),
        kafka_dlq_topic=grab(_require, "KAFKA_DLQ_TOPIC"),
        kafka_client_id=source.get("KAFKA_CLIENT_ID", "cargo-security-pipeline").strip()
        or "cargo-security-pipeline",
        health_file_path=source.get("HEALTH_FILE_PATH", "/tmp/health").strip() or "/tmp/health",
        max_retries=grab(_as_int, "MAX_RETRIES", 5),
        retry_base_delay_seconds=grab(_as_float, "RETRY_BASE_DELAY_SECONDS", 0.5),
        retry_max_delay_seconds=grab(_as_float, "RETRY_MAX_DELAY_SECONDS", 30.0),
        duplicate_window_size=grab(_as_int, "DUPLICATE_WINDOW_SIZE", 1000),
        thermal_high_threshold_c=grab(_as_float, "THERMAL_HIGH_THRESHOLD_C", 8.0),
        thermal_critical_threshold_c=grab(_as_float, "THERMAL_CRITICAL_THRESHOLD_C", 12.0),
        thermal_exposure_alpha=grab(_as_float, "THERMAL_EXPOSURE_ALPHA", 0.01),
        unauthorized_movement_grace_seconds=grab(_as_int, "UNAUTHORIZED_MOVEMENT_GRACE_SECONDS", 60),
        incident_recovery_cooldown_seconds=grab(_as_int, "INCIDENT_RECOVERY_COOLDOWN_SECONDS", 120),
        shipment_key_field=source.get("SHIPMENT_KEY_FIELD", "shipment_id").strip()
        or "shipment_id",
        allowed_geofence_ids=_as_list("ALLOWED_GEOFENCE_IDS", source),
    )

    if errors:
        raise ConfigError("Invalid configuration:\n  - " + "\n  - ".join(errors))

    if settings.sasl_enabled and (
        not settings.kafka_sasl_username or not settings.kafka_sasl_password
    ):
        raise ConfigError(
            "KAFKA_SECURITY_PROTOCOL enables SASL but KAFKA_SASL_USERNAME / "
            "KAFKA_SASL_PASSWORD are not both set"
        )

    if settings.thermal_critical_threshold_c <= settings.thermal_high_threshold_c:
        raise ConfigError(
            "THERMAL_CRITICAL_THRESHOLD_C must be greater than THERMAL_HIGH_THRESHOLD_C"
        )

    if settings.retry_max_delay_seconds < settings.retry_base_delay_seconds:
        raise ConfigError(
            "RETRY_MAX_DELAY_SECONDS must be greater than or equal to RETRY_BASE_DELAY_SECONDS"
        )

    return settings
