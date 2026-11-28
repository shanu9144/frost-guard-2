"""Deterministic incident classification, risk scoring and exposure maths.

Everything here is pure: no I/O, no clocks, no global state. That makes the
rules unit-testable and reproducible from fixtures.

NOTE ON EXPOSURE: ``thermal_exposure`` is an *illustrative* integration of
time-above-threshold temperature. It is NOT a validated cargo spoilage or
cold-chain risk prediction and must not be used for regulatory or quality
decisions. See README.md.
"""

from __future__ import annotations

from typing import List, Optional, Tuple

from .models import Incident, IncidentType, RiskLevel, TelemetryEvent

# Evidence tags emitted in incident payloads. Stable strings so downstream
# consumers and tests can assert on them.
EVIDENCE_UNAUTHORIZED_MOVEMENT = "movement_without_authorization"
EVIDENCE_MOVEMENT_OUTSIDE_GEOFENCE = "movement_outside_allowed_geofence"
EVIDENCE_DOOR_OPEN = "door_open"
EVIDENCE_DOOR_OPEN_WHILE_MOVING = "door_open_while_moving"
EVIDENCE_DOOR_OPEN_UNAUTHORIZED = "door_open_without_authorization"
EVIDENCE_TEMP_HIGH = "temperature_above_high_threshold"
EVIDENCE_TEMP_CRITICAL = "temperature_above_critical_threshold"
EVIDENCE_THERMAL_WITH_CARGO_ACCESS = "thermal_breach_with_concurrent_cargo_access"
EVIDENCE_CROSS_EVENT_CORRELATION = "cross_event_security_thermal_correlation"
EVIDENCE_RECOVERY = "telemetry_back_within_nominal_bounds"
EVIDENCE_RECOVERY_COOLDOWN = "recovery_cooldown_elapsed"


def _clamp_risk(level: RiskLevel) -> RiskLevel:
    return level


def compute_thermal_exposure(
    previous_exposure: float,
    temperature_c: Optional[float],
    high_threshold_c: float,
    delta_seconds: float,
    alpha: float = 1.0,
) -> float:
    """Accumulate illustrative thermal exposure for a reading.

    ``exposure += alpha * (temperature - high_threshold) * delta_seconds`` when
    the reading is above ``high_threshold_c``. Exposure never decreases on its
    own — recovery is represented by the incident closing, not by rewinding the
    accumulated figure.
    """

    if temperature_c is None:
        return previous_exposure
    if delta_seconds < 0:
        delta_seconds = 0.0
    excess = temperature_c - high_threshold_c
    if excess <= 0:
        return previous_exposure
    return previous_exposure + (alpha * excess * delta_seconds)


def classify_risk(
    temperature_c: Optional[float],
    high_threshold_c: float,
    critical_threshold_c: float,
    unauthorized_movement: bool,
    cargo_access: bool,
) -> RiskLevel:
    """Map the observed signals to a single risk level for the event."""

    levels: List[RiskLevel] = []

    if unauthorized_movement and cargo_access:
        levels.append(RiskLevel.CRITICAL)
    elif unauthorized_movement:
        levels.append(RiskLevel.HIGH)
    elif cargo_access:
        levels.append(RiskLevel.MEDIUM)

    if temperature_c is not None:
        if temperature_c >= critical_threshold_c:
            levels.append(RiskLevel.CRITICAL)
        elif temperature_c >= high_threshold_c:
            levels.append(RiskLevel.HIGH)

    if not levels:
        levels.append(RiskLevel.LOW)

    return _clamp_risk(RiskLevel.highest(levels))


def detect_signals(
    event: TelemetryEvent,
    allowed_geofence_ids: Optional[List[str]] = None,
) -> Tuple[bool, bool, bool, List[str]]:
    """Derive ``(unauthorized_movement, cargo_access, thermal_breach, evidence)``.

    - Unauthorized movement: the vehicle reports movement that is not
      authorized, or movement occurring outside every configured geofence.
    - Cargo access: the container door is open (suspicious when unauthorized or
      while the vehicle is moving).
    - Thermal breach: a temperature reading above the configured thresholds.
    """

    allowed = set(allowed_geofence_ids or [])
    evidence: List[str] = []

    movement_outside_geofence = (
        event.movement
        and bool(allowed)
        and (event.geofence_id is None or event.geofence_id not in allowed)
    )
    unauthorized_movement = (event.movement and not event.movement_authorized) or (
        movement_outside_geofence
    )

    cargo_access = event.door_open

    if event.movement and not event.movement_authorized:
        evidence.append(EVIDENCE_UNAUTHORIZED_MOVEMENT)
    if movement_outside_geofence:
        evidence.append(EVIDENCE_MOVEMENT_OUTSIDE_GEOFENCE)
    if event.door_open:
        evidence.append(EVIDENCE_DOOR_OPEN)
    if event.door_open and event.movement:
        evidence.append(EVIDENCE_DOOR_OPEN_WHILE_MOVING)
    if event.door_open and not event.movement_authorized:
        evidence.append(EVIDENCE_DOOR_OPEN_UNAUTHORIZED)

    return unauthorized_movement, cargo_access, False, evidence


def build_incidents(
    event: TelemetryEvent,
    settings,  # noqa: ANN001 - duck-typed Settings to keep this module import-light
    previous_exposure: float = 0.0,
    previous_timestamp: Optional[float] = None,
) -> List[Incident]:
    """Produce the incident(s) implied by a single telemetry event.

    A single event can raise more than one incident — e.g. suspicious cargo
    access *and* a refrigeration failure. When both a cargo-security incident
    and a thermal incident are open for the same vehicle, an additional
    combined incident is emitted with CRITICAL risk.
    """

    high = settings.thermal_high_threshold_c
    critical = settings.thermal_critical_threshold_c
    alpha = getattr(settings, "thermal_exposure_alpha", 1.0)

    unauthorized_movement, cargo_access, _, evidence = detect_signals(
        event, settings.allowed_geofence_ids
    )

    temperature = event.temperature_c
    thermal_breach = temperature is not None and temperature >= high

    delta_seconds = 0.0
    if previous_timestamp is not None and event.timestamp > previous_timestamp:
        delta_seconds = event.timestamp - previous_timestamp

    exposure = compute_thermal_exposure(
        previous_exposure, temperature, high, delta_seconds, alpha
    )

    if thermal_breach:
        evidence.append(
            EVIDENCE_TEMP_CRITICAL if temperature >= critical else EVIDENCE_TEMP_HIGH
        )

    risk = classify_risk(temperature, high, critical, unauthorized_movement, cargo_access)

    incidents: List[Incident] = []

    def make(incident_type: IncidentType, level: RiskLevel, extra: List[str]) -> Incident:
        return Incident(
            incident_id=f"{incident_type.value}:{event.vehicle_id}:{event.shipment_key}",
            incident_type=incident_type,
            vehicle_id=event.vehicle_id,
            risk_level=level,
            first_seen=event.timestamp,
            last_seen=event.timestamp,
            status="OPEN",
            shipment_id=event.shipment_key,
            evidence=list(evidence) + extra,
            event_ids=[event.event_id],
            thermal_exposure=exposure,
            details={
                "container_id": event.container_id,
                "shipment_id": event.shipment_key,
                "temperature_c": temperature,
                "door_open": event.door_open,
                "movement": event.movement,
                "movement_authorized": event.movement_authorized,
                "geofence_id": event.geofence_id,
                "sequence": event.sequence,
            },
        )

    if unauthorized_movement:
        incidents.append(
            make(
                IncidentType.UNAUTHORIZED_MOVEMENT,
                RiskLevel.HIGH if not cargo_access else RiskLevel.CRITICAL,
                [],
            )
        )

    if cargo_access:
        incidents.append(
            make(
                IncidentType.SUSPICIOUS_CARGO_ACCESS,
                RiskLevel.CRITICAL if unauthorized_movement else RiskLevel.MEDIUM,
                [],
            )
        )

    if thermal_breach:
        incidents.append(make(IncidentType.REFRIGERATION_FAILURE, risk, []))

    if thermal_breach and cargo_access:
        incidents.append(
            make(
                IncidentType.COMBINED_CARGO_AND_THERMAL,
                RiskLevel.CRITICAL,
                [EVIDENCE_THERMAL_WITH_CARGO_ACCESS],
            )
        )

    return incidents


def build_correlated_incident(
    event: TelemetryEvent,
    open_incident_types: List[str],
) -> Optional[Incident]:
    """Cross-event correlation of security and thermal incidents.

    When a *cargo-security* incident (unauthorized movement / suspicious cargo
    access) and a *thermal* incident (refrigeration failure) are open for the
    **same shipment** — even though they were raised by different events — a
    combined CRITICAL incident is emitted to make the correlation explicit.

    Returns ``None`` when both halves are not present, or when the same event
    already produced a combined incident (avoiding double emission).
    """

    open_types = set(open_incident_types)

    security_open = bool(
        {IncidentType.UNAUTHORIZED_MOVEMENT.value, IncidentType.SUSPICIOUS_CARGO_ACCESS.value}
        & open_types
    )
    thermal_open = IncidentType.REFRIGERATION_FAILURE.value in open_types

    if not (security_open and thermal_open):
        return None

    # If this very event already produced a same-shipment combined incident, the
    # per-event path handled it — do not emit a duplicate.
    if IncidentType.COMBINED_CARGO_AND_THERMAL.value in open_types:
        return None

    return Incident(
        incident_id=(
            f"{IncidentType.COMBINED_CARGO_AND_THERMAL.value}:"
            f"{event.vehicle_id}:{event.shipment_key}"
        ),
        incident_type=IncidentType.COMBINED_CARGO_AND_THERMAL,
        vehicle_id=event.vehicle_id,
        risk_level=RiskLevel.CRITICAL,
        first_seen=event.timestamp,
        last_seen=event.timestamp,
        status="OPEN",
        shipment_id=event.shipment_key,
        evidence=[EVIDENCE_CROSS_EVENT_CORRELATION],
        event_ids=[event.event_id],
        details={
            "container_id": event.container_id,
            "shipment_id": event.shipment_key,
            "correlated_open_types": sorted(open_types),
            "sequence": event.sequence,
        },
    )


def is_recovery(
    event: TelemetryEvent,
    settings,  # noqa: ANN001
) -> bool:
    """True when an event indicates nominal operation after an incident."""

    temperature = event.temperature_c
    thermal_ok = temperature is None or temperature < settings.thermal_high_threshold_c
    movement_ok = (not event.movement) or event.movement_authorized
    door_ok = not event.door_open
    return thermal_ok and movement_ok and door_ok


def build_recovery_incident(event: TelemetryEvent, cooldown_seconds: float = 0.0) -> Incident:
    """Build the RECOVERY marker incident for a nominal reading.

    ``cooldown_seconds`` records the recovery cooldown that had to elapse before
    the incidents were closed, and adds a stable evidence tag.
    """

    evidence = [EVIDENCE_RECOVERY]
    if cooldown_seconds > 0:
        evidence.append(EVIDENCE_RECOVERY_COOLDOWN)

    return Incident(
        incident_id=f"{IncidentType.RECOVERY.value}:{event.vehicle_id}:{event.shipment_key}",
        incident_type=IncidentType.RECOVERY,
        vehicle_id=event.vehicle_id,
        risk_level=RiskLevel.LOW,
        first_seen=event.timestamp,
        last_seen=event.timestamp,
        status="CLOSED",
        shipment_id=event.shipment_key,
        evidence=evidence,
        event_ids=[event.event_id],
        details={
            "sequence": event.sequence,
            "temperature_c": event.temperature_c,
            "shipment_id": event.shipment_key,
            "recovery_cooldown_seconds": cooldown_seconds,
        },
    )
