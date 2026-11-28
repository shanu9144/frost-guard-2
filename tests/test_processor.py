"""End-to-end unit tests for :mod:`src.processor`.

Drives ``EventProcessor`` against every JSON scenario in ``fixtures/`` and
asserts the incident types, risk levels, evidence, duplicate suppression and
recovery behaviour declared in each fixture's ``expected`` block. Also verifies
DLQ payload construction and that invalid records never raise.

No Kafka broker, network or filesystem beyond fixture reads is required.
"""

from __future__ import annotations

import json

import pytest

from src.models import IncidentType, RiskLevel
from src.processor import EventProcessor


pytestmark = [pytest.mark.unit, pytest.mark.fixture_driven]


# --------------------------------------------------------------------------- #
# Fixture-driven scenarios
# --------------------------------------------------------------------------- #
class TestFixtureScenarios:
    def _process_events(self, processor: EventProcessor, events):
        return [processor.process(evt) for evt in events]

    def test_normal_transit_no_incidents(self, settings, fixture_loader) -> None:
        data = fixture_loader("normal_transit.json")
        processor = EventProcessor(settings)
        results = self._process_events(processor, data["events"])
        assert all(r.ok for r in results)
        assert all(r.incidents == [] for r in results)
        assert processor.state.open_incidents() == []

    def test_authorized_delivery_medium_cargo_access(self, settings, fixture_loader) -> None:
        data = fixture_loader("authorized_delivery.json")
        processor = EventProcessor(settings)
        results = self._process_events(processor, data["events"])
        incident_types = {i.incident_type.value for r in results for i in r.incidents}
        assert set(data["expected"]["incident_types"]) <= incident_types
        cargo = [i for r in results for i in r.incidents
                 if i.incident_type is IncidentType.SUSPICIOUS_CARGO_ACCESS]
        assert cargo and cargo[0].risk_level is RiskLevel.MEDIUM

    def test_unauthorized_movement_high(self, settings, fixture_loader) -> None:
        data = fixture_loader("unauthorized_movement.json")
        processor = EventProcessor(settings)
        results = self._process_events(processor, data["events"])
        incidents = [i for r in results for i in r.incidents]
        types = {i.incident_type.value for i in incidents}
        assert set(data["expected"]["incident_types"]) <= types
        unauth = [i for i in incidents if i.incident_type is IncidentType.UNAUTHORIZED_MOVEMENT]
        assert unauth and unauth[0].risk_level is RiskLevel.HIGH
        for tag in data["expected"]["evidence_contains"]:
            assert any(tag in i.evidence for i in incidents)

    def test_suspicious_cargo_access_critical(self, settings, fixture_loader) -> None:
        data = fixture_loader("suspicious_cargo_access.json")
        processor = EventProcessor(settings)
        results = self._process_events(processor, data["events"])
        incidents = [i for r in results for i in r.incidents]
        types = {i.incident_type.value for i in incidents}
        assert set(data["expected"]["incident_types"]) <= types
        assert all(i.risk_level is RiskLevel.CRITICAL for i in incidents)
        for tag in data["expected"]["evidence_contains"]:
            assert any(tag in i.evidence for i in incidents)

    def test_refrigeration_failure_exposure_positive(self, settings, fixture_loader) -> None:
        data = fixture_loader("refrigeration_failure.json")
        processor = EventProcessor(settings)
        results = self._process_events(processor, data["events"])
        incidents = [i for r in results for i in r.incidents]
        types = {i.incident_type.value for i in incidents}
        assert set(data["expected"]["incident_types"]) <= types
        reefer = [i for i in incidents if i.incident_type is IncidentType.REFRIGERATION_FAILURE]
        assert reefer and reefer[-1].thermal_exposure > 0
        assert reefer[-1].risk_level is RiskLevel.CRITICAL

    def test_combined_incident_all_types(self, settings, fixture_loader) -> None:
        data = fixture_loader("combined_incident.json")
        processor = EventProcessor(settings)
        results = self._process_events(processor, data["events"])
        incidents = [i for r in results for i in r.incidents]
        types = {i.incident_type.value for i in incidents}
        assert set(data["expected"]["incident_types"]) <= types
        for tag in data["expected"]["evidence_contains"]:
            assert any(tag in i.evidence for i in incidents)

    def test_incident_recovery_closes_all(self, settings, fixture_loader) -> None:
        data = fixture_loader("incident_recovery.json")
        processor = EventProcessor(settings)
        results = self._process_events(processor, data["events"])

        # First event opens incidents; the later nominal event (past the
        # recovery cooldown) should recover them.
        recovery_result = results[2]
        recovered_types = {
            i.incident_type.value
            for i in recovery_result.incidents
            if i.incident_type is not IncidentType.RECOVERY
        }
        expected_closed = set(data["expected"]["closed_incident_types"])
        assert expected_closed <= recovered_types
        # A recovery marker must be emitted.
        assert any(i.incident_type is IncidentType.RECOVERY for i in recovery_result.incidents)
        # No incidents left open.
        assert processor.state.open_incidents() == []

    def test_repeated_out_of_order(self, settings, fixture_loader) -> None:
        data = fixture_loader("repeated_out_of_order.json")
        processor = EventProcessor(settings)
        results = self._process_events(processor, data["events"])

        # The duplicate index must be flagged as duplicate.
        dup_index = data["expected"]["duplicate_index"]
        assert results[dup_index].duplicate is True
        # The regressed-sequence event must be flagged out of order.
        assert results[2].out_of_order is True

    def test_invalid_telemetry_all_rejected(self, settings, fixture_loader) -> None:
        data = fixture_loader("invalid_telemetry.json")
        processor = EventProcessor(settings)
        for case in data["events"]:
            raw = case["raw"]
            # Raw string cases must be encoded to bytes to mimic Kafka values.
            if case["case"] == "not_json":
                result = processor.process(raw.encode("utf-8"))
            else:
                result = processor.process(raw)
            assert result.ok is False, f"case {case['case']} should be rejected"
            assert result.error


# --------------------------------------------------------------------------- #
# New behaviours: status emission, shipment separation, cooldown, correlation
# --------------------------------------------------------------------------- #
class TestStatusEmission:
    def test_healthy_event_emits_healthy_status(self, settings, fixture_loader) -> None:
        data = fixture_loader("healthy_status_emission.json")
        processor = EventProcessor(settings)
        results = [processor.process(e) for e in data["events"]]
        expected = data["expected"]
        assert all(r.incidents == [] for r in results)
        status = results[0].status
        assert status is not None
        assert status.healthy is expected["status_healthy"]
        assert status.risk_level.value == expected["status_risk_level"]
        assert status.open_incident_count == expected["status_open_incident_count"]

    def test_status_emitted_for_every_event_including_incidents(self, settings) -> None:
        processor = EventProcessor(settings)
        result = processor.process({
            "event_id": "s1", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "temperature_c": 13.0,
        })
        assert result.status is not None
        assert result.status.healthy is False
        assert "REFRIGERATION_FAILURE" in result.status.incident_types

    def test_status_payload_shape(self, settings) -> None:
        processor = EventProcessor(settings)
        result = processor.process({
            "event_id": "s2", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
        })
        payload = processor.status_payload(result.status)
        assert payload["schema_version"] == "1.0"
        assert payload["status"]["vehicle_id"] == "v"

    def test_duplicate_status_flagged(self, settings) -> None:
        processor = EventProcessor(settings)
        payload = {"event_id": "s3", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0}
        processor.process(payload)
        second = processor.process(payload)
        assert second.status is not None
        assert second.status.duplicate is True


class TestShipmentSeparation:
    def test_breach_confined_to_its_shipment(self, settings, fixture_loader) -> None:
        data = fixture_loader("shipment_separation.json")
        processor = EventProcessor(settings)
        results = [processor.process(e) for e in data["events"]]
        expected = data["expected"]

        breach_types = {
            i.incident_type.value for i in results[0].incidents
        }
        assert set(expected["breach_incident_types"]) <= breach_types
        # The clean shipment must have no incidents and a healthy status.
        assert results[1].incidents == []
        assert results[1].status.healthy is expected["clean_status_healthy"]


class TestRecoveryCooldown:
    def test_incident_not_closed_before_cooldown(self, settings, fixture_loader) -> None:
        data = fixture_loader("recovery_cooldown.json")
        processor = EventProcessor(settings)
        results = [processor.process(e) for e in data["events"]]
        expected = data["expected"]

        # Event 2 is nominal but within the cooldown window: no closure yet.
        assert not any(
            i.incident_type is IncidentType.RECOVERY for i in results[1].incidents
        )
        # Event 3 is past the cooldown: incidents close and a marker is emitted.
        recovered_types = {
            i.incident_type.value
            for i in results[2].incidents
            if i.incident_type is not IncidentType.RECOVERY
        }
        assert set(expected["closed_incident_types"]) <= recovered_types
        assert any(i.incident_type is IncidentType.RECOVERY for i in results[2].incidents)


class TestCrossEventCorrelation:
    def test_combined_incident_from_separate_events(self, settings, fixture_loader) -> None:
        data = fixture_loader("cross_event_correlation.json")
        processor = EventProcessor(settings)
        results = [processor.process(e) for e in data["events"]]
        expected = data["expected"]

        first_types = {i.incident_type.value for i in results[0].incidents}
        assert set(expected["first_event_incident_types"]) <= first_types

        correlated = [
            i for i in results[1].incidents
            if i.incident_type.value == expected["correlated_incident_type"]
        ]
        assert correlated, "combined incident must be raised by correlation"
        assert expected["correlated_evidence"][0] in correlated[0].evidence
        assert correlated[0].risk_level is RiskLevel.CRITICAL


# --------------------------------------------------------------------------- #
# parse()
# --------------------------------------------------------------------------- #
class TestParse:
    def test_parse_bytes(self, settings) -> None:
        processor = EventProcessor(settings)
        raw = json.dumps({
            "event_id": "e", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0
        }).encode("utf-8")
        event, error = processor.parse(raw)
        assert error is None and event.event_id == "e"

    def test_parse_str(self, settings) -> None:
        processor = EventProcessor(settings)
        event, error = processor.parse(
            '{"event_id": "e", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0}'
        )
        assert error is None and event.vehicle_id == "v"

    def test_parse_dict(self, settings) -> None:
        processor = EventProcessor(settings)
        event, error = processor.parse(
            {"event_id": "e", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0}
        )
        assert error is None and event.event_id == "e"

    def test_parse_none_returns_error(self, settings) -> None:
        processor = EventProcessor(settings)
        event, error = processor.parse(None)
        assert event is None
        assert error == "empty record"

    def test_parse_undecodable_bytes(self, settings) -> None:
        processor = EventProcessor(settings)
        event, error = processor.parse(b"\xff\xfe\x00bad")
        assert event is None and "undecodable" in error

    def test_parse_invalid_json(self, settings) -> None:
        processor = EventProcessor(settings)
        event, error = processor.parse("{ not json")
        assert event is None and "invalid JSON" in error

    def test_parse_valid_json_but_invalid_event(self, settings) -> None:
        processor = EventProcessor(settings)
        event, error = processor.parse({"vehicle_id": "v"})
        assert event is None and error


# --------------------------------------------------------------------------- #
# Deduplication at processor level
# --------------------------------------------------------------------------- #
class TestProcessorDedupe:
    def test_second_identical_event_is_duplicate(self, settings) -> None:
        processor = EventProcessor(settings)
        payload = {"event_id": "dup", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0}
        first = processor.process(payload)
        second = processor.process(payload)
        assert first.duplicate is False
        assert second.duplicate is True

    def test_duplicate_does_not_emit_incidents(self, settings) -> None:
        processor = EventProcessor(settings)
        payload = {
            "event_id": "dup2", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "door_open": True,
        }
        processor.process(payload)
        second = processor.process(payload)
        assert second.duplicate is True
        assert second.incidents == []

    def test_processed_event_is_pending_until_confirmed(self, settings) -> None:
        processor = EventProcessor(settings)
        payload = {"event_id": "pending", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0}
        result = processor.process(payload)
        assert result.pending_suppression is True
        assert processor.state.is_committed("pending") is False

    def test_confirm_promotes_event_to_seen(self, settings) -> None:
        processor = EventProcessor(settings)
        result = processor.process(
            {"event_id": "conf", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0}
        )
        processor.confirm(result.event)
        assert processor.state.is_committed("conf") is True

    def test_release_rolls_back_so_event_reprocesses(self, settings) -> None:
        processor = EventProcessor(settings)
        payload = {
            "event_id": "rel", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "door_open": True,
        }
        result = processor.process(payload)
        processor.release(result.event)
        assert processor.state.is_duplicate("rel") is False
        # Reprocessing after release must not be treated as a duplicate.
        again = processor.process(payload)
        assert again.duplicate is False


# --------------------------------------------------------------------------- #
# Payload builders
# --------------------------------------------------------------------------- #
class TestPayloadBuilders:
    def test_incidents_payload_shape(self, settings) -> None:
        processor = EventProcessor(settings)
        result = processor.process({
            "event_id": "e", "vehicle_id": "v", "sequence": 1, "timestamp": 1.0,
            "door_open": True,
        })
        payload = processor.incidents_payload(result.incidents[0])
        assert payload["schema_version"] == "1.0"
        assert "incident" in payload
        assert "exposure_note" in payload
        assert payload["incident"]["incident_type"] == "SUSPICIOUS_CARGO_ACCESS"

    def test_dlq_payload_bytes_preview(self, settings) -> None:
        processor = EventProcessor(settings)
        payload = processor.dlq_payload(b"\xff bad bytes", "undecodable")
        assert payload["schema_version"] == "1.0"
        assert payload["reason"] == "undecodable"
        assert payload["source_topic"] == settings.kafka_input_topic

    def test_dlq_payload_truncates_long_preview(self, settings) -> None:
        processor = EventProcessor(settings)
        payload = processor.dlq_payload("x" * 5000, "too long")
        assert len(payload["raw_preview"]) <= 2048

    def test_dlq_payload_string_raw(self, settings) -> None:
        processor = EventProcessor(settings)
        payload = processor.dlq_payload("some raw", "reason")
        assert "some raw" in payload["raw_preview"]
