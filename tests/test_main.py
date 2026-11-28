"""Unit tests for :mod:`src.main` — pipeline commit gating and health signal.

The critical guarantee under test: the source offset is committed **only after**
every output is delivery-confirmed. On a failed publish the pipeline must roll
back the pending duplicate suppression and leave the offset uncommitted so the
record is redelivered rather than skipped.

All Kafka I/O is mocked; no broker is required.
"""

from __future__ import annotations

import pytest

from src.main import HealthSignal, Pipeline, configure_logging
from src.processor import EventProcessor


pytestmark = pytest.mark.unit


# --------------------------------------------------------------------------- #
# Fakes
# --------------------------------------------------------------------------- #
class FakeMessage:
    def __init__(self, value, key=None, error=None) -> None:
        self._value = value
        self._key = key
        self._error = error

    def value(self):
        return self._value

    def key(self):
        return self._key

    def error(self):
        return self._error


class FakeConnector:
    """Records publishes/commits and lets tests force publish failures."""

    def __init__(self, fail_incident: bool = False, fail_status: bool = False,
                 fail_dlq: bool = False) -> None:
        self.fail_incident = fail_incident
        self.fail_status = fail_status
        self.fail_dlq = fail_dlq
        self.incidents: list = []
        self.statuses: list = []
        self.dlqs: list = []
        self.commits: list = []

    def subscribe(self) -> None:
        pass

    def poll(self, timeout_seconds: float = 1.0):
        return None

    def publish_incident(self, payload, key=None) -> bool:
        self.incidents.append(payload)
        return not self.fail_incident

    def publish_status(self, payload, key=None) -> bool:
        self.statuses.append(payload)
        return not self.fail_status

    def publish_dlq(self, payload, key=None) -> bool:
        self.dlqs.append(payload)
        return not self.fail_dlq

    def commit(self, message) -> None:
        self.commits.append(message)

    def close(self) -> None:
        pass


def _make_pipeline(settings, connector) -> Pipeline:
    processor = EventProcessor(settings)
    return Pipeline(settings, connector, processor)


# --------------------------------------------------------------------------- #
# Health signal
# --------------------------------------------------------------------------- #
class TestHealthSignal:
    def test_ready_writes_file(self, tmp_path) -> None:
        path = tmp_path / "health"
        HealthSignal(str(path)).ready()
        assert path.exists()

    def test_clear_removes_file(self, tmp_path) -> None:
        path = tmp_path / "health"
        signal = HealthSignal(str(path))
        signal.ready()
        signal.clear()
        assert not path.exists()

    def test_clear_missing_file_is_safe(self, tmp_path) -> None:
        HealthSignal(str(tmp_path / "absent")).clear()  # must not raise


# --------------------------------------------------------------------------- #
# Commit gating — happy path
# --------------------------------------------------------------------------- #
class TestCommitGating:
    def test_commits_after_confirmed_publish(self, settings) -> None:
        connector = FakeConnector()
        pipeline = _make_pipeline(settings, connector)
        message = FakeMessage({
            "event_id": "e1", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "temperature_c": 13.0,  # triggers a refrigeration incident
        })

        pipeline._handle_message(message)

        assert len(connector.incidents) == 1
        assert len(connector.statuses) == 1
        assert connector.commits == [message]

    def test_healthy_event_still_publishes_status_and_commits(self, settings) -> None:
        connector = FakeConnector()
        pipeline = _make_pipeline(settings, connector)
        message = FakeMessage({
            "event_id": "e2", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "temperature_c": 3.0,
        })

        pipeline._handle_message(message)

        assert connector.incidents == []
        assert len(connector.statuses) == 1
        assert connector.commits == [message]


# --------------------------------------------------------------------------- #
# Commit gating — failure paths (offset must NOT advance)
# --------------------------------------------------------------------------- #
class TestCommitSafetyOnFailure:
    def test_no_commit_when_incident_publish_fails(self, settings) -> None:
        connector = FakeConnector(fail_incident=True)
        pipeline = _make_pipeline(settings, connector)
        message = FakeMessage({
            "event_id": "f1", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "temperature_c": 13.0,
        })

        pipeline._handle_message(message)

        assert connector.commits == []  # offset left uncommitted for redelivery

    def test_no_commit_when_status_publish_fails(self, settings) -> None:
        connector = FakeConnector(fail_status=True)
        pipeline = _make_pipeline(settings, connector)
        message = FakeMessage({
            "event_id": "f2", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "temperature_c": 3.0,
        })

        pipeline._handle_message(message)

        assert connector.commits == []

    def test_failed_publish_releases_suppression_for_reprocessing(self, settings) -> None:
        connector = FakeConnector(fail_incident=True)
        pipeline = _make_pipeline(settings, connector)
        message = FakeMessage({
            "event_id": "f3", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "temperature_c": 13.0,
        })

        pipeline._handle_message(message)

        # The event must NOT be committed as seen -> redelivery reprocesses it.
        assert pipeline._processor.state.is_duplicate("f3") is False

    def test_successful_retry_after_failure_commits(self, settings) -> None:
        connector = FakeConnector(fail_incident=True)
        pipeline = _make_pipeline(settings, connector)
        payload = {
            "event_id": "f4", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "temperature_c": 13.0,
        }
        pipeline._handle_message(FakeMessage(payload))
        assert connector.commits == []

        # Broker recovers; the same record is redelivered.
        connector.fail_incident = False
        message = FakeMessage(payload)
        pipeline._handle_message(message)

        assert connector.commits == [message]


# --------------------------------------------------------------------------- #
# DLQ and duplicate handling
# --------------------------------------------------------------------------- #
class TestDlqAndDuplicate:
    def test_invalid_record_routed_to_dlq_and_committed(self, settings) -> None:
        connector = FakeConnector()
        pipeline = _make_pipeline(settings, connector)
        message = FakeMessage(b"{ not json")

        pipeline._handle_message(message)

        assert len(connector.dlqs) == 1
        assert connector.commits == [message]

    def test_dlq_publish_failure_leaves_offset_uncommitted(self, settings) -> None:
        connector = FakeConnector(fail_dlq=True)
        pipeline = _make_pipeline(settings, connector)
        message = FakeMessage(b"{ not json")

        pipeline._handle_message(message)

        assert connector.commits == []

    def test_duplicate_committed_without_republishing(self, settings) -> None:
        connector = FakeConnector()
        pipeline = _make_pipeline(settings, connector)
        payload = {
            "event_id": "d1", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
        }
        pipeline._handle_message(FakeMessage(payload))
        pipeline._processor.confirm(pipeline._processor.parse(payload)[0])

        before_incidents = len(connector.incidents)
        second = FakeMessage(payload)
        pipeline._handle_message(second)

        assert len(connector.incidents) == before_incidents  # no re-emit
        assert connector.commits[-1] is second


# --------------------------------------------------------------------------- #
# Logging configuration
# --------------------------------------------------------------------------- #
class TestLogging:
    def test_configure_logging_is_idempotent(self) -> None:
        configure_logging("INFO")
        configure_logging("DEBUG")  # must not raise or duplicate handlers
