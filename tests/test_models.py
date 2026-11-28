"""Unit tests for :mod:`src.models`.

Covers structural + range validation in ``TelemetryEvent.from_dict``, the
ordered ``RiskLevel`` enum helpers, and ``Incident`` serialisation/dedupe keys.
"""

from __future__ import annotations

import pytest

from src.models import (
    Incident,
    IncidentType,
    ProcessingResult,
    RiskLevel,
    StatusRecord,
    TelemetryError,
    TelemetryEvent,
)


pytestmark = pytest.mark.unit


def _valid_payload(**overrides):
    payload = {
        "event_id": "evt-1",
        "vehicle_id": "VEH-1",
        "sequence": 1,
        "timestamp": 1700000000.0,
        "container_id": "CNT-1",
        "temperature_c": 3.0,
        "door_open": False,
        "movement": True,
        "movement_authorized": True,
        "geofence_id": "GF-DEPOT",
        "event_type": "telemetry",
    }
    payload.update(overrides)
    return payload


# --------------------------------------------------------------------------- #
# TelemetryEvent.from_dict — happy path
# --------------------------------------------------------------------------- #
class TestTelemetryEventValid:
    def test_parses_complete_payload(self) -> None:
        event = TelemetryEvent.from_dict(_valid_payload())
        assert event.event_id == "evt-1"
        assert event.vehicle_id == "VEH-1"
        assert event.sequence == 1
        assert event.temperature_c == pytest.approx(3.0)
        assert event.door_open is False

    def test_raw_payload_preserved(self) -> None:
        payload = _valid_payload()
        event = TelemetryEvent.from_dict(payload)
        assert event.raw == payload

    def test_optional_fields_default_when_absent(self) -> None:
        event = TelemetryEvent.from_dict(
            {
                "event_id": "e",
                "vehicle_id": "v",
                "sequence": 0,
                "timestamp": 1.0,
            }
        )
        assert event.container_id is None
        assert event.temperature_c is None
        assert event.door_open is False
        assert event.movement is False
        assert event.movement_authorized is True
        assert event.geofence_id is None

    def test_string_ids_are_stripped(self) -> None:
        event = TelemetryEvent.from_dict(_valid_payload(event_id="  evt-x  "))
        assert event.event_id == "evt-x"

    def test_shipment_id_parsed_when_present(self) -> None:
        event = TelemetryEvent.from_dict(_valid_payload(shipment_id="SHP-9"))
        assert event.shipment_id == "SHP-9"
        assert event.shipment_key == "SHP-9"

    def test_shipment_key_falls_back_to_container(self) -> None:
        event = TelemetryEvent.from_dict(_valid_payload(container_id="CNT-9"))
        assert event.shipment_key == "CNT-9"

    def test_shipment_key_falls_back_to_vehicle_placeholder(self) -> None:
        event = TelemetryEvent.from_dict(
            {"event_id": "e", "vehicle_id": "VEH-9", "sequence": 0, "timestamp": 1.0}
        )
        assert event.shipment_key == "__vehicle__:VEH-9"


# --------------------------------------------------------------------------- #
# Simulator schema compatibility (TELEMETRY_CONTRACT.md)
# --------------------------------------------------------------------------- #
class TestSimulatorSchemaCompatibility:
    """The documented input contract must round-trip through from_dict.

    These cases mirror the field table in ``TELEMETRY_CONTRACT.md`` so a
    separate frostguard-simulator producing byte-compatible records is covered.
    """

    def test_full_documented_payload_accepted(self) -> None:
        payload = {
            "event_id": "evt-sim-001",
            "vehicle_id": "VEH-SIM",
            "container_id": "CNT-SIM",
            "shipment_id": "SHP-SIM",
            "sequence": 7,
            "timestamp": 1700000000.5,
            "temperature_c": 4.25,
            "door_open": True,
            "movement": True,
            "movement_authorized": False,
            "geofence_id": "GF-DEPOT",
            "event_type": "telemetry",
        }
        event = TelemetryEvent.from_dict(payload)
        assert event.event_id == "evt-sim-001"
        assert event.shipment_id == "SHP-SIM"
        assert event.temperature_c == pytest.approx(4.25)
        assert event.door_open is True
        assert event.movement_authorized is False

    def test_minimal_documented_payload_uses_defaults(self) -> None:
        event = TelemetryEvent.from_dict(
            {"event_id": "e", "vehicle_id": "v", "sequence": 0, "timestamp": 1.0}
        )
        assert event.container_id is None
        assert event.shipment_id is None
        assert event.door_open is False
        assert event.movement is False
        assert event.movement_authorized is True
        assert event.geofence_id is None
        assert event.event_type == "telemetry"

    def test_extra_fields_ignored_but_preserved_in_raw(self) -> None:
        payload = _valid_payload(simulator_hint="ignored", battery_pct=87)
        event = TelemetryEvent.from_dict(payload)
        assert event.raw["simulator_hint"] == "ignored"
        assert event.raw["battery_pct"] == 87

    def test_utf8_json_bytes_round_trip(self) -> None:
        import json as _json

        raw = _json.dumps(_valid_payload(shipment_id="SHP-Ü")).encode("utf-8")
        event = TelemetryEvent.from_dict(_json.loads(raw.decode("utf-8")))
        assert event.shipment_id == "SHP-Ü"

    @pytest.mark.parametrize("temp", [-100.0, 0.0, 200.0])
    def test_boundary_temperatures_accepted(self, temp: float) -> None:
        event = TelemetryEvent.from_dict(_valid_payload(temperature_c=temp))
        assert event.temperature_c == pytest.approx(temp)


# --------------------------------------------------------------------------- #
# TelemetryEvent.from_dict — error cases
# --------------------------------------------------------------------------- #
class TestTelemetryEventInvalid:
    def test_non_dict_payload_rejected(self) -> None:
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict("not a dict")  # type: ignore[arg-type]

    @pytest.mark.parametrize("missing", ["event_id", "vehicle_id", "sequence", "timestamp"])
    def test_missing_required_field_rejected(self, missing: str) -> None:
        payload = _valid_payload()
        del payload[missing]
        with pytest.raises(TelemetryError) as excinfo:
            TelemetryEvent.from_dict(payload)
        assert missing in str(excinfo.value)

    def test_null_required_field_rejected(self) -> None:
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict(_valid_payload(event_id=None))

    def test_empty_event_id_rejected(self) -> None:
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict(_valid_payload(event_id="   "))

    def test_negative_sequence_rejected(self) -> None:
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict(_valid_payload(sequence=-3))

    def test_boolean_sequence_rejected(self) -> None:
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict(_valid_payload(sequence=True))

    def test_non_numeric_sequence_rejected(self) -> None:
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict(_valid_payload(sequence="one"))

    def test_zero_or_negative_timestamp_rejected(self) -> None:
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict(_valid_payload(timestamp=0))
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict(_valid_payload(timestamp=-1.0))

    @pytest.mark.parametrize("temp", [-101.0, 201.0, 9999.0])
    def test_out_of_range_temperature_rejected(self, temp: float) -> None:
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict(_valid_payload(temperature_c=temp))

    def test_non_numeric_temperature_rejected(self) -> None:
        with pytest.raises(TelemetryError):
            TelemetryEvent.from_dict(_valid_payload(temperature_c="cold"))

    @pytest.mark.parametrize("flag", ["door_open", "movement", "movement_authorized"])
    def test_non_boolean_flag_rejected(self, flag: str) -> None:
        with pytest.raises(TelemetryError) as excinfo:
            TelemetryEvent.from_dict(_valid_payload(**{flag: "yes"}))
        assert flag in str(excinfo.value)

    def test_null_temperature_is_allowed(self) -> None:
        event = TelemetryEvent.from_dict(_valid_payload(temperature_c=None))
        assert event.temperature_c is None


# --------------------------------------------------------------------------- #
# RiskLevel
# --------------------------------------------------------------------------- #
class TestRiskLevel:
    def test_rank_is_ordered(self) -> None:
        assert RiskLevel.LOW.rank < RiskLevel.MEDIUM.rank
        assert RiskLevel.MEDIUM.rank < RiskLevel.HIGH.rank
        assert RiskLevel.HIGH.rank < RiskLevel.CRITICAL.rank

    def test_highest_of_empty_is_low(self) -> None:
        assert RiskLevel.highest([]) is RiskLevel.LOW

    def test_highest_selects_max(self) -> None:
        assert (
            RiskLevel.highest([RiskLevel.LOW, RiskLevel.CRITICAL, RiskLevel.MEDIUM])
            is RiskLevel.CRITICAL
        )

    def test_highest_single_value(self) -> None:
        assert RiskLevel.highest([RiskLevel.HIGH]) is RiskLevel.HIGH


# --------------------------------------------------------------------------- #
# Incident
# --------------------------------------------------------------------------- #
class TestIncident:
    def _incident(self) -> Incident:
        return Incident(
            incident_id="x:VEH-1",
            incident_type=IncidentType.REFRIGERATION_FAILURE,
            vehicle_id="VEH-1",
            risk_level=RiskLevel.HIGH,
            first_seen=1.0,
            last_seen=2.0,
        )

    def test_dedupe_key_combines_vehicle_shipment_and_type(self) -> None:
        incident = self._incident()
        assert incident.dedupe_key == "VEH-1:__vehicle__:REFRIGERATION_FAILURE"

    def test_dedupe_key_includes_shipment_when_present(self) -> None:
        incident = self._incident()
        incident.shipment_id = "SHP-A"
        assert incident.dedupe_key == "VEH-1:SHP-A:REFRIGERATION_FAILURE"

    def test_to_dict_serialises_enums_to_values(self) -> None:
        data = self._incident().to_dict()
        assert data["incident_type"] == "REFRIGERATION_FAILURE"
        assert data["risk_level"] == "HIGH"
        assert data["status"] == "OPEN"

    def test_default_exposure_unit_is_illustrative(self) -> None:
        assert self._incident().thermal_exposure_unit == "illustrative_degree_seconds"


# --------------------------------------------------------------------------- #
# ProcessingResult
# --------------------------------------------------------------------------- #
class TestProcessingResult:
    def test_ok_true_without_error(self) -> None:
        assert ProcessingResult(event=None).ok is True

    def test_ok_false_with_error(self) -> None:
        assert ProcessingResult(event=None, error="boom").ok is False

    def test_defaults(self) -> None:
        result = ProcessingResult(event=None)
        assert result.incidents == []
        assert result.duplicate is False
        assert result.out_of_order is False
        assert result.status is None
        assert result.pending_suppression is False


# --------------------------------------------------------------------------- #
# StatusRecord
# --------------------------------------------------------------------------- #
class TestStatusRecord:
    def _record(self) -> StatusRecord:
        return StatusRecord(
            event_id="e",
            vehicle_id="VEH-1",
            shipment_id="SHP-1",
            container_id="CNT-1",
            sequence=1,
            timestamp=1.0,
            risk_level=RiskLevel.LOW,
            temperature_c=3.0,
            door_open=False,
            movement=True,
            movement_authorized=True,
            geofence_id="GF-DEPOT",
            healthy=True,
            duplicate=False,
            out_of_order=False,
            open_incident_count=0,
        )

    def test_to_dict_serialises_risk_enum(self) -> None:
        data = self._record().to_dict()
        assert data["risk_level"] == "LOW"
        assert data["healthy"] is True
        assert data["open_incident_count"] == 0

    def test_defaults_for_incident_lists(self) -> None:
        record = self._record()
        assert record.open_incident_types == []
        assert record.incident_types == []
