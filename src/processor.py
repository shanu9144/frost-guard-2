"""Per-event processing pipeline: validate → dedupe → classify → update → emit.

The processor is transport-agnostic and pure with respect to I/O: it takes a
raw record and returns a :class:`ProcessingResult`. The connector layer is
responsible for actually publishing incidents.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Dict, List, Optional, Tuple

from . import rules
from .models import (
    Incident,
    IncidentType,
    ProcessingResult,
    RiskLevel,
    StatusRecord,
    TelemetryError,
    TelemetryEvent,
)
from .state import IncidentStateStore

logger = logging.getLogger(__name__)


class EventProcessor:
    """Stateful, thread-safe event processor.

    Delivery semantics: at-least-once. The connector commits offsets only after
    an event's outputs have been *delivery-confirmed* (or safely routed to the
    DLQ). Duplicate suppression is two-phase: an ``event_id`` is marked
    *pending* while its outputs are in flight and only promoted to *seen* once
    delivery is confirmed. If delivery fails, the pending marker is rolled back
    so the redelivered record is reprocessed rather than silently dropped.

    State is scoped per **vehicle and shipment**.
    """

    def __init__(self, settings, state: Optional[IncidentStateStore] = None) -> None:  # noqa: ANN001
        self._settings = settings
        self._state = state or IncidentStateStore(
            duplicate_window_size=getattr(settings, "duplicate_window_size", 1000)
        )

    @property
    def state(self) -> IncidentStateStore:
        return self._state

    # ------------------------------------------------------------------ #
    # Parsing
    # ------------------------------------------------------------------ #
    def parse(self, raw: Any) -> Tuple[Optional[TelemetryEvent], Optional[str]]:
        """Decode bytes/str/dict into a validated event.

        Returns ``(event, None)`` on success or ``(None, reason)`` on failure.
        """

        if raw is None:
            return None, "empty record"

        payload: Any = raw
        if isinstance(raw, (bytes, bytearray)):
            try:
                payload = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                return None, f"undecodable payload: {exc}"
        elif isinstance(raw, str):
            try:
                payload = json.loads(raw)
            except json.JSONDecodeError as exc:
                return None, f"invalid JSON: {exc}"

        try:
            return TelemetryEvent.from_dict(payload), None
        except TelemetryError as exc:
            return None, str(exc)

    # ------------------------------------------------------------------ #
    # Processing
    # ------------------------------------------------------------------ #
    def process(self, raw: Any) -> ProcessingResult:
        """Process one raw record end-to-end.

        Never raises for bad input — invalid telemetry comes back as a failed
        :class:`ProcessingResult` so the caller can DLQ it and keep the stream
        moving.
        """

        event, error = self.parse(raw)
        if event is None:
            logger.warning("rejected telemetry record: %s", error)
            return ProcessingResult(event=None, error=error or "invalid telemetry")

        return self.process_event(event)

    def process_event(self, event: TelemetryEvent) -> ProcessingResult:
        """Process an already-parsed event.

        The caller must, once outputs are delivery-confirmed, call
        :meth:`confirm` with the returned event id; on failure it must call
        :meth:`release`. Until one of those happens the event id is only
        *pending* and will not be committed as permanently seen.
        """

        state = self._state
        shipment_key = event.shipment_key

        if state.is_duplicate(event.event_id):
            logger.info(
                "suppressed duplicate event_id=%s vehicle=%s shipment=%s",
                event.event_id,
                event.vehicle_id,
                shipment_key,
            )
            status = self._status_record(
                event, incidents=[], duplicate=True, out_of_order=False
            )
            return ProcessingResult(event=event, duplicate=True, status=status)

        # Two-phase suppression: mark pending (not yet seen) so a concurrent
        # redelivery within this cycle is still suppressed, while remaining
        # safe to roll back if publishing fails.
        state.defer_suppression(event.event_id)

        out_of_order = state.observe_sequence(
            event.vehicle_id, event.sequence, event.timestamp, shipment_key
        )

        previous_incidents = state.all_incidents()
        previous_exposure = self._exposure_for(previous_incidents, event.vehicle_id, shipment_key)
        previous_timestamp = self._last_timestamp_for(
            previous_incidents, event.vehicle_id, shipment_key
        )

        incidents = rules.build_incidents(
            event,
            self._settings,
            previous_exposure=previous_exposure,
            previous_timestamp=previous_timestamp,
        )

        emitted: List[Incident] = []
        for incident in incidents:
            if out_of_order:
                # Out-of-order readings may be stale; record evidence but never
                # let them escalate the incident's first_seen/last_seen window.
                incident.first_seen = min(
                    incident.first_seen, previous_timestamp or incident.first_seen
                )
                incident.last_seen = max(
                    incident.last_seen, previous_timestamp or incident.last_seen
                )
                incident.evidence.append("out_of_order_event")
            emitted.append(state.upsert_incident(incident))

        # Track continuous-nominal streaks for cooldown-aware recovery.
        if incidents:
            state.note_breach(event.vehicle_id, shipment_key)
        elif rules.is_recovery(event, self._settings):
            state.note_nominal(event.vehicle_id, shipment_key, event.timestamp)

        # Cross-event correlation: a security incident and a thermal incident
        # open for the same shipment, raised by *different* events, escalate to
        # a combined CRITICAL incident.
        open_types = state.open_incident_types(event.vehicle_id, shipment_key)
        correlated = rules.build_correlated_incident(event, open_types)
        if correlated is not None:
            emitted.append(state.upsert_incident(correlated))

        if not incidents and rules.is_recovery(event, self._settings):
            emitted.extend(self._recover(event, shipment_key))

        status = self._status_record(
            event,
            incidents=emitted,
            duplicate=False,
            out_of_order=out_of_order,
        )

        return ProcessingResult(
            event=event,
            incidents=emitted,
            out_of_order=out_of_order,
            status=status,
            pending_suppression=True,
        )

    # ------------------------------------------------------------------ #
    # Two-phase suppression lifecycle
    # ------------------------------------------------------------------ #
    def confirm(self, event: TelemetryEvent) -> None:
        """Promote a processed event to permanently seen (delivery confirmed)."""

        self._state.commit_suppression(event.event_id)

    def release(self, event: TelemetryEvent) -> None:
        """Roll back a pending event after a failed publish so it is retried."""

        self._state.rollback_suppression(event.event_id)

    # ------------------------------------------------------------------ #
    # Recovery
    # ------------------------------------------------------------------ #
    def _recover(self, event: TelemetryEvent, shipment_key: str) -> List[Incident]:
        """Close open incidents for a shipment back within bounds.

        Closure is gated by ``INCIDENT_RECOVERY_COOLDOWN_SECONDS`` of continuous
        nominal telemetry: incidents are only closed once the cooldown elapses,
        so a brief blip does not flap incidents open/closed.
        """

        cooldown = float(getattr(self._settings, "incident_recovery_cooldown_seconds", 0) or 0)
        if not self._state.cooldown_elapsed(
            event.vehicle_id, shipment_key, event.timestamp, cooldown
        ):
            logger.debug(
                "recovery pending cooldown vehicle=%s shipment=%s cooldown=%.1fs",
                event.vehicle_id,
                shipment_key,
                cooldown,
            )
            return []

        closed: List[Incident] = []
        for incident_type in (
            IncidentType.UNAUTHORIZED_MOVEMENT,
            IncidentType.SUSPICIOUS_CARGO_ACCESS,
            IncidentType.REFRIGERATION_FAILURE,
            IncidentType.COMBINED_CARGO_AND_THERMAL,
        ):
            incident = self._state.close_incident(
                event.vehicle_id, incident_type, event.timestamp, shipment_key
            )
            if incident is not None:
                logger.info(
                    "recovered incident type=%s vehicle=%s shipment=%s",
                    incident_type.value,
                    event.vehicle_id,
                    shipment_key,
                )
                closed.append(incident)

        if closed:
            marker = rules.build_recovery_incident(event, cooldown)
            marker.details["recovered_incident_types"] = [
                inc.incident_type.value for inc in closed
            ]
            closed.append(marker)

        return closed

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    @staticmethod
    def _exposure_for(
        incidents: List[Incident], vehicle_id: str, shipment_key: str
    ) -> float:
        values = [
            inc.thermal_exposure
            for inc in incidents
            if inc.vehicle_id == vehicle_id and (inc.shipment_id or "") == shipment_key
        ]
        return max(values) if values else 0.0

    @staticmethod
    def _last_timestamp_for(
        incidents: List[Incident], vehicle_id: str, shipment_key: str
    ) -> Optional[float]:
        values = [
            inc.last_seen
            for inc in incidents
            if inc.vehicle_id == vehicle_id and (inc.shipment_id or "") == shipment_key
        ]
        return max(values) if values else None

    def _status_record(
        self,
        event: TelemetryEvent,
        incidents: List[Incident],
        duplicate: bool,
        out_of_order: bool,
    ) -> StatusRecord:
        """Build the enriched, continuously-emitted status record.

        Emitted for *every* valid event — including healthy vehicles — so
        downstream consumers always see a fresh per-shipment view.
        """

        shipment_key = event.shipment_key
        open_types = self._state.open_incident_types(event.vehicle_id, shipment_key)
        incident_types = sorted({inc.incident_type.value for inc in incidents})

        event_risk = rules.classify_risk(
            event.temperature_c,
            self._settings.thermal_high_threshold_c,
            self._settings.thermal_critical_threshold_c,
            *_detect_flags(event, self._settings),
        )
        if incidents:
            event_risk = RiskLevel.highest([event_risk, *[inc.risk_level for inc in incidents]])

        healthy = not open_types and not incidents

        return StatusRecord(
            event_id=event.event_id,
            vehicle_id=event.vehicle_id,
            shipment_id=shipment_key,
            container_id=event.container_id,
            sequence=event.sequence,
            timestamp=event.timestamp,
            risk_level=event_risk,
            temperature_c=event.temperature_c,
            door_open=event.door_open,
            movement=event.movement,
            movement_authorized=event.movement_authorized,
            geofence_id=event.geofence_id,
            healthy=healthy,
            duplicate=duplicate,
            out_of_order=out_of_order,
            open_incident_count=len(open_types),
            open_incident_types=open_types,
            incident_types=incident_types,
        )

    def incidents_payload(self, incident: Incident) -> Dict[str, Any]:
        """Serialise an incident for the incidents topic."""

        return {
            "schema_version": "1.0",
            "incident": incident.to_dict(),
            "exposure_note": (
                "thermal_exposure is illustrative degree-seconds above threshold, "
                "not a validated cargo spoilage prediction"
            ),
        }

    def status_payload(self, status: StatusRecord) -> Dict[str, Any]:
        """Serialise a status record for the status topic."""

        return {
            "schema_version": "1.0",
            "status": status.to_dict(),
        }

    def dlq_payload(self, raw: Any, reason: str) -> Dict[str, Any]:
        """Serialise an unprocessable record for the dead-letter topic."""

        preview: str
        try:
            preview = raw.decode("utf-8", errors="replace") if isinstance(raw, (bytes, bytearray)) else str(raw)
        except Exception:  # pragma: no cover - defensive
            preview = "<unprintable>"
        return {
            "schema_version": "1.0",
            "reason": reason,
            "raw_preview": preview[:2048],
            "source_topic": self._settings.kafka_input_topic,
        }


def _detect_flags(event: TelemetryEvent, settings) -> Tuple[bool, bool]:  # noqa: ANN001
    """Return ``(unauthorized_movement, cargo_access)`` for risk classification."""

    unauthorized_movement, cargo_access, _, _ = rules.detect_signals(
        event, settings.allowed_geofence_ids
    )
    return unauthorized_movement, cargo_access
