"""Unit tests for :mod:`src.rules` — the pure detection/classification engine.

The rules module has no I/O, so every case here is deterministic. Tests cover
signal detection, risk classification per signal combination, the illustrative
thermal-exposure accumulation, combined-incident emission and recovery.
"""

from __future__ import annotations

import pytest

from src import rules
from src.models import IncidentType, RiskLevel, TelemetryEvent


pytestmark = pytest.mark.unit


def make_event(**overrides) -> TelemetryEvent:
    """Build a validated TelemetryEvent with sensible nominal defaults."""
    payload = {
        "event_id": "evt-1",
        "vehicle_id": "VEH-1",
        "sequence": 1,
        "timestamp": 1700000000.0,
        "container_id": "CNT-1",
        "temperature_c": 3.0,
        "door_open": False,
        "movement": False,
        "movement_authorized": True,
        "geofence_id": "GF-DEPOT",
    }
    payload.update(overrides)
    return TelemetryEvent.from_dict(payload)


# --------------------------------------------------------------------------- #
# compute_thermal_exposure
# --------------------------------------------------------------------------- #
class TestComputeThermalExposure:
    def test_no_temperature_returns_previous(self) -> None:
        assert rules.compute_thermal_exposure(5.0, None, 8.0, 60.0) == pytest.approx(5.0)

    def test_below_threshold_does_not_accumulate(self) -> None:
        assert rules.compute_thermal_exposure(0.0, 5.0, 8.0, 60.0) == pytest.approx(0.0)

    def test_exactly_at_threshold_does_not_accumulate(self) -> None:
        assert rules.compute_thermal_exposure(0.0, 8.0, 8.0, 60.0) == pytest.approx(0.0)

    def test_above_threshold_accumulates(self) -> None:
        # alpha=1, excess=2, dt=60 -> 120
        result = rules.compute_thermal_exposure(0.0, 10.0, 8.0, 60.0, alpha=1.0)
        assert result == pytest.approx(120.0)

    def test_alpha_scales_exposure(self) -> None:
        result = rules.compute_thermal_exposure(0.0, 10.0, 8.0, 60.0, alpha=0.5)
        assert result == pytest.approx(60.0)

    def test_accumulates_on_top_of_previous(self) -> None:
        result = rules.compute_thermal_exposure(100.0, 10.0, 8.0, 60.0, alpha=1.0)
        assert result == pytest.approx(220.0)

    def test_negative_delta_is_clamped_to_zero(self) -> None:
        result = rules.compute_thermal_exposure(0.0, 10.0, 8.0, -60.0, alpha=1.0)
        assert result == pytest.approx(0.0)

    def test_exposure_never_decreases_below_previous(self) -> None:
        result = rules.compute_thermal_exposure(50.0, 2.0, 8.0, 60.0)
        assert result == pytest.approx(50.0)


# --------------------------------------------------------------------------- #
# classify_risk
# --------------------------------------------------------------------------- #
class TestClassifyRisk:
    @pytest.mark.parametrize(
        "unauth, cargo, expected",
        [
            (False, False, RiskLevel.LOW),
            (True, False, RiskLevel.HIGH),
            (False, True, RiskLevel.MEDIUM),
            (True, True, RiskLevel.CRITICAL),
        ],
    )
    def test_security_signal_combinations(self, unauth, cargo, expected) -> None:
        assert (
            rules.classify_risk(None, 8.0, 12.0, unauth, cargo) is expected
        )

    @pytest.mark.parametrize(
        "temp, expected",
        [
            (7.9, RiskLevel.LOW),
            (8.0, RiskLevel.HIGH),
            (11.9, RiskLevel.HIGH),
            (12.0, RiskLevel.CRITICAL),
            (20.0, RiskLevel.CRITICAL),
        ],
    )
    def test_thermal_signal_combinations(self, temp, expected) -> None:
        assert (
            rules.classify_risk(temp, 8.0, 12.0, False, False) is expected
        )

    def test_thermal_and_unauthorized_keeps_highest(self) -> None:
        # unauthorized -> HIGH, temp critical -> CRITICAL, overall CRITICAL
        assert (
            rules.classify_risk(15.0, 8.0, 12.0, True, False) is RiskLevel.CRITICAL
        )


# --------------------------------------------------------------------------- #
# detect_signals
# --------------------------------------------------------------------------- #
class TestDetectSignals:
    def test_nominal_event_has_no_signals(self) -> None:
        unauth, cargo, _, evidence = rules.detect_signals(
            make_event(), ["GF-DEPOT"]
        )
        assert unauth is False
        assert cargo is False
        assert evidence == []

    def test_unauthorized_movement_flagged(self) -> None:
        unauth, _, _, evidence = rules.detect_signals(
            make_event(movement=True, movement_authorized=False), ["GF-DEPOT"]
        )
        assert unauth is True
        assert rules.EVIDENCE_UNAUTHORIZED_MOVEMENT in evidence

    def test_movement_outside_geofence_flagged(self) -> None:
        unauth, _, _, evidence = rules.detect_signals(
            make_event(movement=True, geofence_id="GF-UNKNOWN"), ["GF-DEPOT"]
        )
        assert unauth is True
        assert rules.EVIDENCE_MOVEMENT_OUTSIDE_GEOFENCE in evidence

    def test_movement_with_no_geofence_when_allowlist_set_is_unauthorized(self) -> None:
        unauth, _, _, _ = rules.detect_signals(
            make_event(movement=True, geofence_id=None), ["GF-DEPOT"]
        )
        assert unauth is True

    def test_movement_authorized_inside_geofence_is_ok(self) -> None:
        unauth, _, _, _ = rules.detect_signals(
            make_event(movement=True, geofence_id="GF-DEPOT"), ["GF-DEPOT"]
        )
        assert unauth is False

    def test_empty_allowlist_means_no_geofence_check(self) -> None:
        unauth, _, _, _ = rules.detect_signals(
            make_event(movement=True, geofence_id="GF-ANYTHING"), []
        )
        assert unauth is False

    def test_door_open_is_cargo_access(self) -> None:
        _, cargo, _, evidence = rules.detect_signals(make_event(door_open=True), ["GF-DEPOT"])
        assert cargo is True
        assert rules.EVIDENCE_DOOR_OPEN in evidence

    def test_door_open_while_moving_evidence(self) -> None:
        _, _, _, evidence = rules.detect_signals(
            make_event(door_open=True, movement=True), ["GF-DEPOT"]
        )
        assert rules.EVIDENCE_DOOR_OPEN_WHILE_MOVING in evidence

    def test_door_open_unauthorized_evidence(self) -> None:
        _, _, _, evidence = rules.detect_signals(
            make_event(door_open=True, movement=False, movement_authorized=False),
            ["GF-DEPOT"],
        )
        assert rules.EVIDENCE_DOOR_OPEN_UNAUTHORIZED in evidence


# --------------------------------------------------------------------------- #
# build_incidents
# --------------------------------------------------------------------------- #
class TestBuildIncidents:
    def test_nominal_event_builds_no_incidents(self, settings) -> None:
        assert rules.build_incidents(make_event(), settings) == []

    def test_unauthorized_movement_incident_high(self, settings) -> None:
        incidents = rules.build_incidents(
            make_event(movement=True, movement_authorized=False), settings
        )
        types = {inc.incident_type for inc in incidents}
        assert IncidentType.UNAUTHORIZED_MOVEMENT in types
        assert all(
            inc.risk_level is RiskLevel.HIGH
            for inc in incidents
            if inc.incident_type is IncidentType.UNAUTHORIZED_MOVEMENT
        )

    def test_cargo_access_alone_is_medium(self, settings) -> None:
        incidents = rules.build_incidents(make_event(door_open=True), settings)
        cargo = [i for i in incidents if i.incident_type is IncidentType.SUSPICIOUS_CARGO_ACCESS]
        assert cargo and cargo[0].risk_level is RiskLevel.MEDIUM

    def test_unauthorized_and_cargo_is_critical(self, settings) -> None:
        incidents = rules.build_incidents(
            make_event(door_open=True, movement=True, movement_authorized=False), settings
        )
        types = {i.incident_type for i in incidents}
        assert IncidentType.UNAUTHORIZED_MOVEMENT in types
        assert IncidentType.SUSPICIOUS_CARGO_ACCESS in types
        assert all(i.risk_level is RiskLevel.CRITICAL for i in incidents)

    def test_thermal_breach_builds_refrigeration_incident(self, settings) -> None:
        incidents = rules.build_incidents(make_event(temperature_c=9.5), settings)
        reefer = [i for i in incidents if i.incident_type is IncidentType.REFRIGERATION_FAILURE]
        assert reefer and reefer[0].risk_level is RiskLevel.HIGH

    def test_critical_temperature_is_critical(self, settings) -> None:
        incidents = rules.build_incidents(make_event(temperature_c=13.2), settings)
        reefer = [i for i in incidents if i.incident_type is IncidentType.REFRIGERATION_FAILURE]
        assert reefer and reefer[0].risk_level is RiskLevel.CRITICAL

    def test_combined_incident_emitted_when_thermal_and_cargo(self, settings) -> None:
        incidents = rules.build_incidents(
            make_event(temperature_c=14.4, door_open=True), settings
        )
        types = {i.incident_type for i in incidents}
        assert IncidentType.COMBINED_CARGO_AND_THERMAL in types
        combined = [
            i for i in incidents if i.incident_type is IncidentType.COMBINED_CARGO_AND_THERMAL
        ][0]
        assert combined.risk_level is RiskLevel.CRITICAL
        assert rules.EVIDENCE_THERMAL_WITH_CARGO_ACCESS in combined.evidence

    def test_exposure_accumulates_with_previous(self, settings) -> None:
        incidents = rules.build_incidents(
            make_event(temperature_c=10.0, timestamp=1700000060.0),
            settings,
            previous_exposure=0.0,
            previous_timestamp=1700000000.0,
        )
        reefer = [i for i in incidents if i.incident_type is IncidentType.REFRIGERATION_FAILURE][0]
        # alpha=0.01, excess=2.0, dt=60 -> 1.2
        assert reefer.thermal_exposure == pytest.approx(1.2)

    def test_incident_carries_event_id_and_details(self, settings) -> None:
        incidents = rules.build_incidents(make_event(event_id="evt-42"), settings)
        assert incidents == [] or incidents  # nominal -> none
        incidents = rules.build_incidents(
            make_event(event_id="evt-42", door_open=True), settings
        )
        assert "evt-42" in incidents[0].event_ids
        assert incidents[0].details["sequence"] == 1


# --------------------------------------------------------------------------- #
# Recovery
# --------------------------------------------------------------------------- #
class TestRecovery:
    def test_nominal_event_is_recovery(self, settings) -> None:
        assert rules.is_recovery(make_event(temperature_c=2.0), settings) is True

    def test_high_temperature_is_not_recovery(self, settings) -> None:
        assert rules.is_recovery(make_event(temperature_c=9.0), settings) is False

    def test_open_door_is_not_recovery(self, settings) -> None:
        assert rules.is_recovery(make_event(door_open=True), settings) is False

    def test_unauthorized_movement_is_not_recovery(self, settings) -> None:
        assert (
            rules.is_recovery(
                make_event(movement=True, movement_authorized=False), settings
            )
            is False
        )

    def test_authorized_movement_is_still_recovery(self, settings) -> None:
        assert (
            rules.is_recovery(make_event(movement=True, movement_authorized=True), settings)
            is True
        )

    def test_build_recovery_incident_marker(self) -> None:
        marker = rules.build_recovery_incident(make_event(event_id="evt-r"))
        assert marker.incident_type is IncidentType.RECOVERY
        assert marker.status == "CLOSED"
        assert marker.risk_level is RiskLevel.LOW
        assert rules.EVIDENCE_RECOVERY in marker.evidence

    def test_build_recovery_incident_records_cooldown(self) -> None:
        marker = rules.build_recovery_incident(make_event(event_id="evt-r"), 120.0)
        assert rules.EVIDENCE_RECOVERY_COOLDOWN in marker.evidence
        assert marker.details["recovery_cooldown_seconds"] == 120.0

    def test_build_recovery_incident_no_cooldown_tag_when_zero(self) -> None:
        marker = rules.build_recovery_incident(make_event(event_id="evt-r"), 0.0)
        assert rules.EVIDENCE_RECOVERY_COOLDOWN not in marker.evidence


# --------------------------------------------------------------------------- #
# Cross-event correlation
# --------------------------------------------------------------------------- #
class TestCrossEventCorrelation:
    def test_no_correlation_without_both_halves(self) -> None:
        event = make_event()
        assert rules.build_correlated_incident(event, []) is None
        assert rules.build_correlated_incident(
            event, [IncidentType.REFRIGERATION_FAILURE.value]
        ) is None
        assert rules.build_correlated_incident(
            event, [IncidentType.SUSPICIOUS_CARGO_ACCESS.value]
        ) is None

    def test_correlation_with_security_and_thermal_open(self) -> None:
        event = make_event(event_id="evt-x", shipment_id="SHP-A")
        correlated = rules.build_correlated_incident(
            event,
            [
                IncidentType.REFRIGERATION_FAILURE.value,
                IncidentType.UNAUTHORIZED_MOVEMENT.value,
            ],
        )
        assert correlated is not None
        assert correlated.incident_type is IncidentType.COMBINED_CARGO_AND_THERMAL
        assert correlated.risk_level is RiskLevel.CRITICAL
        assert rules.EVIDENCE_CROSS_EVENT_CORRELATION in correlated.evidence
        assert correlated.shipment_id == "SHP-A"

    def test_no_double_emission_when_combined_already_open(self) -> None:
        event = make_event()
        correlated = rules.build_correlated_incident(
            event,
            [
                IncidentType.REFRIGERATION_FAILURE.value,
                IncidentType.SUSPICIOUS_CARGO_ACCESS.value,
                IncidentType.COMBINED_CARGO_AND_THERMAL.value,
            ],
        )
        assert correlated is None
