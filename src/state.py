"""In-memory incident state store with duplicate suppression.

WARNING: state lives only in process memory. It is intentionally NOT persisted.
All open incidents, sequence watermarks and duplicate-suppression windows are
lost when the process restarts, and there is no cross-replica coordination.
See README.md ("State and durability").

State is scoped by **vehicle and shipment** (``vehicle_id`` + ``shipment_key``)
so a single vehicle carrying two shipments tracks each shipment's incidents,
watermarks and recovery cooldowns independently.

Duplicate suppression is split into two phases so a *failed publish* never
causes an event to be silently dropped (see ``defer_suppression`` /
``commit_suppression``): an event id is only recorded as seen once its output
has been delivery-confirmed. Until then it sits in a bounded *pending* set that
``is_duplicate`` still honours, preventing reprocessing within the same poll
cycle while remaining safe to roll back on failure.
"""

from __future__ import annotations

import threading
from collections import OrderedDict
from typing import Dict, Iterable, List, Optional, Tuple

from .models import Incident, IncidentType


def state_key(vehicle_id: str, shipment_key: str) -> str:
    """Canonical ``vehicle:shipment`` state key."""

    return f"{vehicle_id}:{shipment_key or '__vehicle__'}"


class IncidentStateStore:
    """Thread-safe in-memory store for incidents and event bookkeeping.

    The store is deliberately small and allocation-light so it stays within a
    bounded per-slot memory budget.
    """

    def __init__(self, duplicate_window_size: int = 1000) -> None:
        self._lock = threading.RLock()
        self._duplicate_window_size = max(1, int(duplicate_window_size))
        self._seen_event_ids: "OrderedDict[str, None]" = OrderedDict()
        self._pending_event_ids: "OrderedDict[str, None]" = OrderedDict()
        self._last_sequence: Dict[str, int] = {}
        self._last_timestamp: Dict[str, float] = {}
        self._incidents: Dict[str, Incident] = {}
        # Timestamp at which continuous nominal telemetry began for a state key,
        # used to enforce the recovery cooldown before closing incidents.
        self._nominal_since: Dict[str, float] = {}

    # ------------------------------------------------------------------ #
    # Duplicate suppression
    # ------------------------------------------------------------------ #
    def is_duplicate(self, event_id: str) -> bool:
        """Return True if ``event_id`` is already committed *or* pending."""

        with self._lock:
            return event_id in self._seen_event_ids or event_id in self._pending_event_ids

    def is_committed(self, event_id: str) -> bool:
        """Return True only if ``event_id`` has been committed as seen."""

        with self._lock:
            return event_id in self._seen_event_ids

    def mark_seen(self, event_id: str) -> None:
        """Record ``event_id`` as processed, evicting the oldest if over budget."""

        with self._lock:
            self._pending_event_ids.pop(event_id, None)
            if event_id in self._seen_event_ids:
                self._seen_event_ids.move_to_end(event_id)
                return
            self._seen_event_ids[event_id] = None
            while len(self._seen_event_ids) > self._duplicate_window_size:
                self._seen_event_ids.popitem(last=False)

    def defer_suppression(self, event_id: str) -> None:
        """Mark ``event_id`` as in-flight so it is not reprocessed before its
        output is confirmed, without committing it as permanently seen."""

        with self._lock:
            if event_id in self._seen_event_ids:
                return
            self._pending_event_ids[event_id] = None
            while len(self._pending_event_ids) > self._duplicate_window_size:
                self._pending_event_ids.popitem(last=False)

    def commit_suppression(self, event_id: str) -> None:
        """Promote a pending ``event_id`` to permanently seen (delivery confirmed)."""

        self.mark_seen(event_id)

    def rollback_suppression(self, event_id: str) -> None:
        """Drop a pending ``event_id`` so a retried delivery is reprocessed."""

        with self._lock:
            self._pending_event_ids.pop(event_id, None)

    def duplicate_window_count(self) -> int:
        with self._lock:
            return len(self._seen_event_ids)

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending_event_ids)

    # ------------------------------------------------------------------ #
    # Ordering
    # ------------------------------------------------------------------ #
    def observe_sequence(
        self, vehicle_id: str, sequence: int, timestamp: float, shipment_key: str = ""
    ) -> bool:
        """Track the watermark for ``vehicle:shipment``.

        Returns ``True`` when the event is considered out of order, i.e. its
        sequence is at or below the highest sequence already observed for that
        state key. Watermarks only move forward.
        """

        key = state_key(vehicle_id, shipment_key)
        with self._lock:
            previous_seq = self._last_sequence.get(key)
            previous_ts = self._last_timestamp.get(key)
            out_of_order = False
            if previous_seq is not None and sequence <= previous_seq:
                out_of_order = True
            if previous_ts is not None and timestamp < previous_ts:
                out_of_order = True

            if previous_seq is None or sequence > previous_seq:
                self._last_sequence[key] = sequence
            if previous_ts is None or timestamp > previous_ts:
                self._last_timestamp[key] = timestamp
            return out_of_order

    def last_sequence(self, vehicle_id: str, shipment_key: str = "") -> Optional[int]:
        with self._lock:
            return self._last_sequence.get(state_key(vehicle_id, shipment_key))

    def last_timestamp(self, vehicle_id: str, shipment_key: str = "") -> Optional[float]:
        with self._lock:
            return self._last_timestamp.get(state_key(vehicle_id, shipment_key))

    # ------------------------------------------------------------------ #
    # Recovery cooldown
    # ------------------------------------------------------------------ #
    def note_nominal(self, vehicle_id: str, shipment_key: str, timestamp: float) -> None:
        """Record that nominal telemetry was seen at ``timestamp``.

        The *first* nominal timestamp for a state key is retained so the caller
        can tell how long the asset has been continuously nominal.
        """

        key = state_key(vehicle_id, shipment_key)
        with self._lock:
            if key not in self._nominal_since:
                self._nominal_since[key] = timestamp

    def note_breach(self, vehicle_id: str, shipment_key: str) -> None:
        """Reset the nominal streak — a breach interrupts the cooldown."""

        with self._lock:
            self._nominal_since.pop(state_key(vehicle_id, shipment_key), None)

    def nominal_since(self, vehicle_id: str, shipment_key: str = "") -> Optional[float]:
        with self._lock:
            return self._nominal_since.get(state_key(vehicle_id, shipment_key))

    def cooldown_elapsed(
        self, vehicle_id: str, shipment_key: str, timestamp: float, cooldown_seconds: float
    ) -> bool:
        """True when the asset has been continuously nominal for the cooldown."""

        started = self.nominal_since(vehicle_id, shipment_key)
        if started is None:
            return False
        return (timestamp - started) >= cooldown_seconds

    # ------------------------------------------------------------------ #
    # Incidents
    # ------------------------------------------------------------------ #
    def get_open_incident(
        self, vehicle_id: str, incident_type: IncidentType, shipment_key: str = ""
    ) -> Optional[Incident]:
        with self._lock:
            key = f"{vehicle_id}:{shipment_key or '__vehicle__'}:{incident_type.value}"
            incident = self._incidents.get(key)
            if incident is not None and incident.status == "OPEN":
                return incident
            return None

    def upsert_incident(self, incident: Incident) -> Incident:
        """Insert or merge ``incident`` keyed by vehicle + shipment + type.

        Merging extends ``last_seen``, unions evidence/event ids and keeps the
        highest risk level observed.
        """

        with self._lock:
            existing = self._incidents.get(incident.dedupe_key)
            if existing is None:
                self._incidents[incident.dedupe_key] = incident
                return incident

            existing.last_seen = max(existing.last_seen, incident.last_seen)
            existing.first_seen = min(existing.first_seen, incident.first_seen)
            existing.status = incident.status
            for item in incident.evidence:
                if item not in existing.evidence:
                    existing.evidence.append(item)
            for event_id in incident.event_ids:
                if event_id not in existing.event_ids:
                    existing.event_ids.append(event_id)
            existing.thermal_exposure = max(
                existing.thermal_exposure, incident.thermal_exposure
            )
            if incident.risk_level.rank > existing.risk_level.rank:
                existing.risk_level = incident.risk_level
            existing.details.update(incident.details)
            return existing

    def close_incident(
        self,
        vehicle_id: str,
        incident_type: IncidentType,
        timestamp: float,
        shipment_key: str = "",
    ) -> Optional[Incident]:
        with self._lock:
            key = f"{vehicle_id}:{shipment_key or '__vehicle__'}:{incident_type.value}"
            incident = self._incidents.get(key)
            if incident is None or incident.status != "OPEN":
                return None
            incident.status = "RECOVERED"
            incident.last_seen = max(incident.last_seen, timestamp)
            return incident

    def open_incidents(
        self, vehicle_id: Optional[str] = None, shipment_key: Optional[str] = None
    ) -> List[Incident]:
        with self._lock:
            result = [inc for inc in self._incidents.values() if inc.status == "OPEN"]
        if vehicle_id is not None:
            result = [inc for inc in result if inc.vehicle_id == vehicle_id]
        if shipment_key is not None:
            result = [inc for inc in result if (inc.shipment_id or "") == shipment_key]
        return result

    def open_incident_types(
        self, vehicle_id: str, shipment_key: str = ""
    ) -> List[str]:
        """Distinct open incident types for a ``vehicle:shipment`` pair."""

        return sorted(
            {
                inc.incident_type.value
                for inc in self.open_incidents(vehicle_id, shipment_key or None)
                if (inc.shipment_id or "") == shipment_key
            }
        )

    def all_incidents(self) -> List[Incident]:
        with self._lock:
            return list(self._incidents.values())

    def snapshot(self) -> Dict[str, object]:
        """Small, serialisable view used by tests and health reporting."""

        with self._lock:
            return {
                "tracked_vehicles": len({k.split(":", 1)[0] for k in self._last_sequence}),
                "tracked_states": len(self._last_sequence),
                "known_incidents": len(self._incidents),
                "open_incidents": len([i for i in self._incidents.values() if i.status == "OPEN"]),
                "duplicate_window_count": len(self._seen_event_ids),
                "pending_count": len(self._pending_event_ids),
            }

    def reset(self) -> None:
        with self._lock:
            self._seen_event_ids.clear()
            self._pending_event_ids.clear()
            self._last_sequence.clear()
            self._last_timestamp.clear()
            self._nominal_since.clear()
            self._incidents.clear()

    def evidence_for(self, vehicle_id: str) -> Iterable[str]:
        with self._lock:
            for incident in self._incidents.values():
                if incident.vehicle_id == vehicle_id:
                    yield from incident.evidence
