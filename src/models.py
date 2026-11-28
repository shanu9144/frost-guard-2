"""Domain models for telemetry events and detected incidents."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class IncidentType(str, Enum):
    """Categories of incident the Phase 1 rules engine can raise."""

    UNAUTHORIZED_MOVEMENT = "UNAUTHORIZED_VEHICLE_MOVEMENT"
    SUSPICIOUS_CARGO_ACCESS = "SUSPICIOUS_CARGO_ACCESS"
    REFRIGERATION_FAILURE = "REFRIGERATION_FAILURE"
    COMBINED_CARGO_AND_THERMAL = "COMBINED_CARGO_SECURITY_AND_THERMAL_INCIDENT"
    RECOVERY = "INCIDENT_RECOVERY"


class RiskLevel(str, Enum):
    """Ordered risk levels; ``max`` comparison relies on declaration order."""

    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"

    @property
    def rank(self) -> int:
        return list(RiskLevel).index(self)

    @classmethod
    def highest(cls, levels: List["RiskLevel"]) -> "RiskLevel":
        if not levels:
            return cls.LOW
        return max(levels, key=lambda level: level.rank)


class TelemetryError(ValueError):
    """Raised when a raw telemetry record cannot be parsed/validated."""


@dataclass
class TelemetryEvent:
    """A single validated telemetry reading from a vehicle/container."""

    event_id: str
    vehicle_id: str
    sequence: int
    timestamp: float
    container_id: Optional[str] = None
    shipment_id: Optional[str] = None
    temperature_c: Optional[float] = None
    door_open: bool = False
    movement: bool = False
    movement_authorized: bool = True
    geofence_id: Optional[str] = None
    event_type: str = "telemetry"
    raw: Dict[str, Any] = field(default_factory=dict)

    @property
    def shipment_key(self) -> str:
        """Stable shipment dimension used for per-shipment state.

        Falls back to ``container_id`` (then a per-vehicle placeholder) so state
        stays separate per vehicle *and* per shipment without requiring the
        optional field to be present.
        """

        return self.shipment_id or self.container_id or f"__vehicle__:{self.vehicle_id}"


    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "TelemetryEvent":
        """Parse and validate a raw dict into a :class:`TelemetryEvent`.

        Raises :class:`TelemetryError` with a human-readable reason on any
        structural or type problem. Callers route failures to the DLQ.
        """

        if not isinstance(payload, dict):
            raise TelemetryError("payload is not a JSON object")

        def need(key: str) -> Any:
            if key not in payload or payload[key] is None:
                raise TelemetryError(f"missing required field: {key}")
            return payload[key]

        event_id = str(need("event_id")).strip()
        if not event_id:
            raise TelemetryError("event_id must be a non-empty string")

        vehicle_id = str(need("vehicle_id")).strip()
        if not vehicle_id:
            raise TelemetryError("vehicle_id must be a non-empty string")

        raw_sequence = need("sequence")
        if isinstance(raw_sequence, bool) or not isinstance(raw_sequence, (int, float)):
            raise TelemetryError(f"sequence must be numeric, got {type(raw_sequence).__name__}")
        sequence = int(raw_sequence)
        if sequence < 0:
            raise TelemetryError("sequence must be >= 0")

        raw_ts = need("timestamp")
        if isinstance(raw_ts, bool) or not isinstance(raw_ts, (int, float)):
            raise TelemetryError(f"timestamp must be numeric, got {type(raw_ts).__name__}")
        timestamp = float(raw_ts)
        if timestamp <= 0:
            raise TelemetryError("timestamp must be > 0")

        temperature_c: Optional[float] = None
        if payload.get("temperature_c") is not None:
            raw_temp = payload["temperature_c"]
            if isinstance(raw_temp, bool) or not isinstance(raw_temp, (int, float)):
                raise TelemetryError(
                    f"temperature_c must be numeric, got {type(raw_temp).__name__}"
                )
            temperature_c = float(raw_temp)
            if not (-100.0 <= temperature_c <= 200.0):
                raise TelemetryError(
                    f"temperature_c out of plausible range (-100..200): {temperature_c}"
                )

        for flag in ("door_open", "movement", "movement_authorized"):
            if flag in payload and payload[flag] is not None and not isinstance(payload[flag], bool):
                raise TelemetryError(f"{flag} must be a boolean")

        return cls(
            event_id=event_id,
            vehicle_id=vehicle_id,
            sequence=sequence,
            timestamp=timestamp,
            container_id=(str(payload["container_id"]).strip() if payload.get("container_id") else None),
            shipment_id=(str(payload["shipment_id"]).strip() if payload.get("shipment_id") else None),
            temperature_c=temperature_c,
            door_open=bool(payload.get("door_open", False)),
            movement=bool(payload.get("movement", False)),
            movement_authorized=bool(payload.get("movement_authorized", True)),
            geofence_id=(str(payload["geofence_id"]).strip() if payload.get("geofence_id") else None),
            event_type=str(payload.get("event_type", "telemetry")),
            raw=dict(payload),
        )


@dataclass
class Incident:
    """An incident tracked in the in-memory state store."""

    incident_id: str
    incident_type: IncidentType
    vehicle_id: str
    risk_level: RiskLevel
    first_seen: float
    last_seen: float
    status: str = "OPEN"
    shipment_id: Optional[str] = None
    evidence: List[str] = field(default_factory=list)
    event_ids: List[str] = field(default_factory=list)
    thermal_exposure: float = 0.0
    thermal_exposure_unit: str = "illustrative_degree_seconds"
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["incident_type"] = self.incident_type.value
        data["risk_level"] = self.risk_level.value
        return data

    @property
    def dedupe_key(self) -> str:
        """Identity used to merge repeated events into one incident.

        Scoped by vehicle **and** shipment so the same vehicle carrying two
        separate shipments tracks each shipment's incidents independently.
        """

        return f"{self.vehicle_id}:{self.shipment_id or '__vehicle__'}:{self.incident_type.value}"


@dataclass
class StatusRecord:
    """Enriched, continuously emitted per-event status (healthy vehicles too).

    Emitted to ``KAFKA_STATUS_TOPIC`` for *every* valid telemetry event so
    downstream consumers always have a fresh view of each vehicle/shipment,
    whether or not an incident is active.
    """

    event_id: str
    vehicle_id: str
    shipment_id: Optional[str]
    container_id: Optional[str]
    sequence: int
    timestamp: float
    risk_level: RiskLevel
    temperature_c: Optional[float]
    door_open: bool
    movement: bool
    movement_authorized: bool
    geofence_id: Optional[str]
    healthy: bool
    duplicate: bool
    out_of_order: bool
    open_incident_count: int
    open_incident_types: List[str] = field(default_factory=list)
    incident_types: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["risk_level"] = self.risk_level.value
        return data


@dataclass
class ProcessingResult:
    """Outcome of processing a single telemetry event."""

    event: Optional[TelemetryEvent]
    incidents: List[Incident] = field(default_factory=list)
    duplicate: bool = False
    out_of_order: bool = False
    error: Optional[str] = None
    status: Optional[StatusRecord] = None
    pending_suppression: bool = False

    @property
    def ok(self) -> bool:
        return self.error is None
