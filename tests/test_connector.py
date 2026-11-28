"""Unit tests for :mod:`src.connector`.

Covers Kafka client config construction (no hardcoded brokers/credentials),
the ``RetryPolicy`` exponential backoff, and the broker-verification gate.
The ``confluent_kafka`` client is patched via monkeypatch so no broker is
needed; when the client is genuinely unavailable the tests skip the parts
that require it.
"""

from __future__ import annotations

import pytest

from src import connector


pytestmark = pytest.mark.unit


# --------------------------------------------------------------------------- #
# Client config builders
# --------------------------------------------------------------------------- #
class TestConfigBuilders:
    def test_common_config_uses_settings_only(self, settings) -> None:
        config = connector.build_common_config(settings)
        assert config["bootstrap.servers"] == settings.kafka_bootstrap_servers
        assert config["client.id"] == settings.kafka_client_id
        assert config["security.protocol"] == settings.kafka_security_protocol

    def test_sasl_credentials_included_when_enabled(self, settings) -> None:
        config = connector.build_common_config(settings)
        assert config["sasl.mechanism"] == settings.kafka_sasl_mechanism
        assert config["sasl.username"] == settings.kafka_sasl_username
        assert config["sasl.password"] == settings.kafka_sasl_password

    def test_sasl_credentials_omitted_for_plaintext(self, env_factory) -> None:
        from src.config import load_settings

        env = env_factory(KAFKA_SECURITY_PROTOCOL="PLAINTEXT")
        settings = load_settings(env)
        config = connector.build_common_config(settings)
        assert "sasl.username" not in config
        assert "sasl.password" not in config

    def test_consumer_config_has_group_and_offset_settings(self, settings) -> None:
        config = connector.build_consumer_config(settings)
        assert config["group.id"] == settings.kafka_consumer_group_id
        assert config["auto.offset.reset"] == settings.kafka_auto_offset_reset
        assert config["enable.auto.commit"] is False
        assert config["enable.partition.eof"] is False

    def test_producer_config_uses_acks_all_and_idempotence(self, settings) -> None:
        config = connector.build_producer_config(settings)
        assert config["acks"] == "all"
        assert config["enable.idempotence"] is True

    def test_consumer_config_superset_of_common(self, settings) -> None:
        common = connector.build_common_config(settings)
        consumer = connector.build_consumer_config(settings)
        assert set(common.items()) <= set(consumer.items())


# --------------------------------------------------------------------------- #
# RetryPolicy
# --------------------------------------------------------------------------- #
class TestRetryPolicy:
    def test_first_attempt_has_no_delay(self) -> None:
        policy = connector.RetryPolicy(max_retries=5, base_delay=0.5, max_delay=30.0)
        assert policy.delay_for(1) == pytest.approx(0.5)

    def test_delay_doubles_each_attempt(self) -> None:
        policy = connector.RetryPolicy(max_retries=5, base_delay=0.5, max_delay=30.0)
        assert policy.delay_for(2) == pytest.approx(1.0)
        assert policy.delay_for(3) == pytest.approx(2.0)

    def test_delay_capped_at_max(self) -> None:
        policy = connector.RetryPolicy(max_retries=10, base_delay=0.5, max_delay=4.0)
        assert policy.delay_for(10) == pytest.approx(4.0)

    def test_max_delay_never_below_base(self) -> None:
        policy = connector.RetryPolicy(max_retries=5, base_delay=5.0, max_delay=1.0)
        assert policy.max_delay == pytest.approx(5.0)

    def test_run_succeeds_first_attempt(self) -> None:
        policy = connector.RetryPolicy(3, 0.0, 0.0)
        calls = []
        assert policy.run(lambda: calls.append(1)) is True
        assert len(calls) == 1

    def test_run_retries_until_success(self, monkeypatch) -> None:
        monkeypatch.setattr(connector.time, "sleep", lambda _: None)
        policy = connector.RetryPolicy(3, 0.0, 0.0)
        attempts = {"n": 0}

        def flaky():
            attempts["n"] += 1
            if attempts["n"] < 3:
                raise RuntimeError("transient")

        assert policy.run(flaky) is True
        assert attempts["n"] == 3

    def test_run_returns_false_after_exhausting_retries(self, monkeypatch) -> None:
        monkeypatch.setattr(connector.time, "sleep", lambda _: None)
        policy = connector.RetryPolicy(2, 0.0, 0.0)

        def always_fail():
            raise RuntimeError("permanent")

        assert policy.run(always_fail) is False

    def test_max_retries_floor_of_one(self) -> None:
        policy = connector.RetryPolicy(0, 0.0, 0.0)
        assert policy.max_retries == 1


# --------------------------------------------------------------------------- #
# Broker verification gate
# --------------------------------------------------------------------------- #
class TestBrokerVerification:
    def test_verification_returns_false_when_client_unavailable(
        self, monkeypatch, settings
    ) -> None:
        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", False)
        assert connector.verify_broker_and_topics(settings) is False

    def test_verification_false_when_broker_unreachable(self, monkeypatch, settings) -> None:
        class FakeAdmin:
            def __init__(self, _config):
                pass

            def list_topics(self, timeout=None):
                raise RuntimeError("connection refused")

        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", True)
        monkeypatch.setattr(connector, "AdminClient", FakeAdmin)
        assert connector.verify_broker_and_topics(settings) is False

    def test_verification_true_when_all_topics_present(self, monkeypatch, settings) -> None:
        required = {
            settings.kafka_input_topic,
            settings.kafka_incident_topic,
            settings.kafka_status_topic,
            settings.kafka_dlq_topic,
        }

        class FakeMetadata:
            topics = {name: object() for name in required}

        class FakeAdmin:
            def __init__(self, _config):
                pass

            def list_topics(self, timeout=None):
                return FakeMetadata()

        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", True)
        monkeypatch.setattr(connector, "AdminClient", FakeAdmin)
        assert connector.verify_broker_and_topics(settings) is True

    def test_verification_false_when_a_topic_missing(self, monkeypatch, settings) -> None:
        class FakeMetadata:
            topics = {settings.kafka_input_topic: object()}

        class FakeAdmin:
            def __init__(self, _config):
                pass

            def list_topics(self, timeout=None):
                return FakeMetadata()

        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", True)
        monkeypatch.setattr(connector, "AdminClient", FakeAdmin)
        assert connector.verify_broker_and_topics(settings) is False


# --------------------------------------------------------------------------- #
# KafkaConnector with mocked client
# --------------------------------------------------------------------------- #
class TestKafkaConnector:
    def test_constructor_raises_without_client(self, monkeypatch, settings) -> None:
        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", False)
        with pytest.raises(RuntimeError):
            connector.KafkaConnector(settings)

    def test_subscribe_uses_input_topic(self, monkeypatch, settings) -> None:
        subscribed = {}

        class FakeConsumer:
            def __init__(self, _config):
                pass

            def subscribe(self, topics):
                subscribed["topics"] = topics

        class FakeProducer:
            def __init__(self, _config):
                pass

        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", True)
        monkeypatch.setattr(connector, "Consumer", FakeConsumer)
        monkeypatch.setattr(connector, "Producer", FakeProducer)

        conn = connector.KafkaConnector(settings)
        conn.subscribe()
        assert subscribed["topics"] == [settings.kafka_input_topic]

    def test_publish_serialises_and_flushes(self, monkeypatch, settings) -> None:
        produced = {}

        class FakeConsumer:
            def __init__(self, _config):
                pass

        class FakeProducer:
            def __init__(self, _config):
                pass

            def produce(self, topic, value=None, key=None, on_delivery=None):
                produced["topic"] = topic
                produced["value"] = value
                produced["key"] = key
                if on_delivery is not None:
                    on_delivery(None, None)  # simulate broker acknowledgement

            def flush(self, timeout=None):
                return 0

        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", True)
        monkeypatch.setattr(connector, "Consumer", FakeConsumer)
        monkeypatch.setattr(connector, "Producer", FakeProducer)

        conn = connector.KafkaConnector(settings)
        assert conn.publish("some.topic", {"a": 1}, key="k") is True
        assert produced["topic"] == "some.topic"
        assert produced["key"] == "k"

    def test_publish_returns_false_when_delivery_report_errors(
        self, monkeypatch, settings
    ) -> None:
        monkeypatch.setattr(connector.time, "sleep", lambda _: None)

        class FakeConsumer:
            def __init__(self, _config):
                pass

        class FakeProducer:
            def __init__(self, _config):
                pass

            def produce(self, topic, value=None, key=None, on_delivery=None):
                if on_delivery is not None:
                    on_delivery(RuntimeError("broker rejected"), None)

            def flush(self, timeout=None):
                return 0

        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", True)
        monkeypatch.setattr(connector, "Consumer", FakeConsumer)
        monkeypatch.setattr(connector, "Producer", FakeProducer)

        conn = connector.KafkaConnector(settings)
        assert conn.publish("some.topic", {"a": 1}) is False

    def test_publish_status_uses_status_topic(self, monkeypatch, settings) -> None:
        produced = {}

        class FakeConsumer:
            def __init__(self, _config):
                pass

        class FakeProducer:
            def __init__(self, _config):
                pass

            def produce(self, topic, value=None, key=None, on_delivery=None):
                produced["topic"] = topic
                if on_delivery is not None:
                    on_delivery(None, None)

            def flush(self, timeout=None):
                return 0

        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", True)
        monkeypatch.setattr(connector, "Consumer", FakeConsumer)
        monkeypatch.setattr(connector, "Producer", FakeProducer)

        conn = connector.KafkaConnector(settings)
        assert conn.publish_status({"status": {}}, key="v") is True
        assert produced["topic"] == settings.kafka_status_topic

    def test_publish_fails_when_queue_not_drained(self, monkeypatch, settings) -> None:
        monkeypatch.setattr(connector.time, "sleep", lambda _: None)

        class FakeConsumer:
            def __init__(self, _config):
                pass

        class FakeProducer:
            def __init__(self, _config):
                pass

            def produce(self, *args, **kwargs):
                pass

            def flush(self, timeout=None):
                return 5  # messages still queued -> retry then fail

        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", True)
        monkeypatch.setattr(connector, "Consumer", FakeConsumer)
        monkeypatch.setattr(connector, "Producer", FakeProducer)

        conn = connector.KafkaConnector(settings)
        assert conn.publish("some.topic", {"a": 1}) is False

    def test_close_is_idempotent(self, monkeypatch, settings) -> None:
        class FakeConsumer:
            def __init__(self, _config):
                self.closed = 0

            def close(self):
                self.closed += 1

        class FakeProducer:
            def __init__(self, _config):
                pass

            def flush(self, timeout=None):
                return 0

        monkeypatch.setattr(connector, "KAFKA_AVAILABLE", True)
        monkeypatch.setattr(connector, "Consumer", FakeConsumer)
        monkeypatch.setattr(connector, "Producer", FakeProducer)

        conn = connector.KafkaConnector(settings)
        conn.close()
        conn.close()  # must not raise
