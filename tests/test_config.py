"""Unit tests for :mod:`src.config` environment loading and validation.

Covers the fail-fast contract: a misconfigured pod must report *every* problem
at once, and cross-field rules (SASL, thermal thresholds, retry delays) must be
enforced. All environment access is via explicit mappings — no real env needed.
"""

from __future__ import annotations

import pytest

from src.config import ConfigError, Settings, load_settings


pytestmark = pytest.mark.unit


# --------------------------------------------------------------------------- #
# Happy path
# --------------------------------------------------------------------------- #
class TestValidConfig:
    def test_loads_all_fields_from_environment(self, settings: Settings) -> None:
        """A complete environment yields a fully populated Settings object."""
        assert settings.kafka_bootstrap_servers == "broker.test:9092"
        assert settings.kafka_consumer_group_id == "cargo-security-test"
        assert settings.kafka_input_topic == "telemetry.in"
        assert settings.kafka_incident_topic == "incidents.out"
        assert settings.kafka_status_topic == "status.out"
        assert settings.kafka_dlq_topic == "telemetry.dlq"

    def test_numeric_types_are_coerced(self, settings: Settings) -> None:
        assert settings.max_retries == 5
        assert settings.retry_base_delay_seconds == pytest.approx(0.5)
        assert settings.thermal_high_threshold_c == pytest.approx(8.0)
        assert settings.thermal_critical_threshold_c == pytest.approx(12.0)

    def test_boolean_false_string_parses(self, settings: Settings) -> None:
        assert settings.kafka_enable_auto_commit is False

    def test_allowed_geofences_split_and_trimmed(self, settings: Settings) -> None:
        assert settings.allowed_geofence_ids == [
            "GF-DEPOT",
            "GF-CORRIDOR",
            "GF-DELIVERY-DOCK",
        ]

    def test_recovery_cooldown_and_shipment_key_defaults(self, settings: Settings) -> None:
        assert settings.incident_recovery_cooldown_seconds == 120
        assert settings.shipment_key_field == "shipment_id"

    def test_sasl_enabled_for_sasl_protocol(self, settings: Settings) -> None:
        assert settings.sasl_enabled is True

    def test_defaults_applied_when_optional_vars_absent(self, env_factory) -> None:
        env = env_factory(
            KAFKA_SECURITY_PROTOCOL=None,
            KAFKA_SASL_MECHANISM=None,
            KAFKA_CLIENT_ID=None,
            KAFKA_AUTO_OFFSET_RESET=None,
            MAX_RETRIES=None,
            LOG_LEVEL=None,
        )
        settings = load_settings(env)
        assert settings.kafka_security_protocol == "SASL_PLAINTEXT"
        assert settings.kafka_sasl_mechanism == "SCRAM-SHA-512"
        assert settings.kafka_client_id == "cargo-security-pipeline"
        assert settings.kafka_auto_offset_reset == "earliest"
        assert settings.max_retries == 5


# --------------------------------------------------------------------------- #
# Missing required variables
# --------------------------------------------------------------------------- #
class TestMissingRequired:
    @pytest.mark.parametrize(
        "variable",
        [
            "KAFKA_BOOTSTRAP_SERVERS",
            "KAFKA_SASL_USERNAME",
            "KAFKA_SASL_PASSWORD",
            "KAFKA_CONSUMER_GROUP_ID",
            "KAFKA_INPUT_TOPIC",
            "KAFKA_INCIDENT_TOPIC",
            "KAFKA_STATUS_TOPIC",
            "KAFKA_DLQ_TOPIC",
        ],
    )
    def test_each_required_variable_is_enforced(self, env_factory, variable: str) -> None:
        with pytest.raises(ConfigError) as excinfo:
            load_settings(env_factory(**{variable: None}))
        assert variable in str(excinfo.value)

    def test_all_missing_variables_reported_together(self, env_factory) -> None:
        """Fail-fast must list every problem, not just the first."""
        env = env_factory(
            KAFKA_BOOTSTRAP_SERVERS=None,
            KAFKA_INPUT_TOPIC=None,
            KAFKA_DLQ_TOPIC=None,
        )
        with pytest.raises(ConfigError) as excinfo:
            load_settings(env)
        message = str(excinfo.value)
        assert "KAFKA_BOOTSTRAP_SERVERS" in message
        assert "KAFKA_INPUT_TOPIC" in message
        assert "KAFKA_DLQ_TOPIC" in message

    def test_whitespace_only_value_treated_as_missing(self, env_factory) -> None:
        with pytest.raises(ConfigError):
            load_settings(env_factory(KAFKA_BOOTSTRAP_SERVERS="   "))


# --------------------------------------------------------------------------- #
# Type coercion errors
# --------------------------------------------------------------------------- #
class TestInvalidTypes:
    def test_non_integer_retries_rejected(self, env_factory) -> None:
        with pytest.raises(ConfigError) as excinfo:
            load_settings(env_factory(MAX_RETRIES="many"))
        assert "MAX_RETRIES" in str(excinfo.value)

    def test_non_float_threshold_rejected(self, env_factory) -> None:
        with pytest.raises(ConfigError) as excinfo:
            load_settings(env_factory(THERMAL_HIGH_THRESHOLD_C="hot"))
        assert "THERMAL_HIGH_THRESHOLD_C" in str(excinfo.value)

    def test_invalid_boolean_rejected(self, env_factory) -> None:
        with pytest.raises(ConfigError) as excinfo:
            load_settings(env_factory(KAFKA_ENABLE_AUTO_COMMIT="maybe"))
        assert "KAFKA_ENABLE_AUTO_COMMIT" in str(excinfo.value)

    @pytest.mark.parametrize("raw", ["1", "true", "yes", "on"])
    def test_truthy_boolean_variants(self, env_factory, raw: str) -> None:
        settings = load_settings(env_factory(KAFKA_ENABLE_AUTO_COMMIT=raw))
        assert settings.kafka_enable_auto_commit is True


# --------------------------------------------------------------------------- #
# Cross-field validation
# --------------------------------------------------------------------------- #
class TestCrossFieldValidation:
    def test_sasl_protocol_without_credentials_rejected(self, env_factory) -> None:
        env = env_factory(
            KAFKA_SECURITY_PROTOCOL="SASL_SSL",
            KAFKA_SASL_USERNAME=None,
            KAFKA_SASL_PASSWORD=None,
        )
        with pytest.raises(ConfigError) as excinfo:
            load_settings(env)
        assert "SASL" in str(excinfo.value)

    def test_plaintext_protocol_does_not_require_credentials(self, env_factory) -> None:
        env = env_factory(
            KAFKA_SECURITY_PROTOCOL="PLAINTEXT",
            KAFKA_SASL_USERNAME=None,
            KAFKA_SASL_PASSWORD=None,
        )
        settings = load_settings(env)
        assert settings.sasl_enabled is False

    def test_critical_threshold_must_exceed_high(self, env_factory) -> None:
        env = env_factory(THERMAL_HIGH_THRESHOLD_C="12.0", THERMAL_CRITICAL_THRESHOLD_C="8.0")
        with pytest.raises(ConfigError) as excinfo:
            load_settings(env)
        assert "THERMAL_CRITICAL_THRESHOLD_C" in str(excinfo.value)

    def test_equal_thresholds_rejected(self, env_factory) -> None:
        env = env_factory(THERMAL_HIGH_THRESHOLD_C="10.0", THERMAL_CRITICAL_THRESHOLD_C="10.0")
        with pytest.raises(ConfigError):
            load_settings(env)

    def test_max_retry_delay_below_base_rejected(self, env_factory) -> None:
        env = env_factory(RETRY_BASE_DELAY_SECONDS="5.0", RETRY_MAX_DELAY_SECONDS="1.0")
        with pytest.raises(ConfigError) as excinfo:
            load_settings(env)
        assert "RETRY_MAX_DELAY_SECONDS" in str(excinfo.value)

    def test_settings_is_frozen(self, settings: Settings) -> None:
        with pytest.raises(Exception):
            settings.max_retries = 99  # type: ignore[misc]
