"""Circular geofences evaluated with the Haversine great-circle distance.

Design
------
* Coordinate system: **WGS84**, latitude/longitude in **decimal degrees**,
  radius in **meters**.
* Zone definitions come exclusively from the ``GEOFENCE_ZONES_JSON``
  environment variable (a JSON array). There is no external database and no
  mapping API.
* Membership is computed **directly from GPS telemetry** — the incoming
  ``geofence_id`` field is never trusted for membership decisions.

The module is pure (no I/O, no clocks) so it is fully unit-testable.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Sequence

# Mean Earth radius (IUGG mean radius). WGS84-compatible for the accuracy this
# pipeline needs; the difference from the equatorial radius is < 0.5 %.
EARTH_RADIUS_METERS = 6371008.8


class GeofenceConfigError(ValueError):
    """Raised when ``GEOFENCE_ZONES_JSON`` is malformed or inconsistent."""


def haversine_meters(
    latitude_a: float,
    longitude_a: float,
    latitude_b: float,
    longitude_b: float,
) -> float:
    """Great-circle distance between two WGS84 points, in meters."""

    phi_a = math.radians(latitude_a)
    phi_b = math.radians(latitude_b)
    delta_phi = math.radians(latitude_b - latitude_a)
    delta_lambda = math.radians(longitude_b - longitude_a)

    sin_half_phi = math.sin(delta_phi / 2.0)
    sin_half_lambda = math.sin(delta_lambda / 2.0)
    a = sin_half_phi * sin_half_phi + math.cos(phi_a) * math.cos(phi_b) * (
        sin_half_lambda * sin_half_lambda
    )
    # Clamp guards against floating-point drift pushing ``a`` just past 1.0.
    a = min(1.0, max(0.0, a))
    return 2.0 * EARTH_RADIUS_METERS * math.asin(math.sqrt(a))


@dataclass(frozen=True)
class GeofenceZone:
    """A single circular geofence."""

    id: str
    name: str
    latitude: float
    longitude: float
    radius_meters: float

    def contains(self, latitude: float, longitude: float) -> bool:
        """True when the point lies within this zone's radius."""

        return (
            haversine_meters(latitude, longitude, self.latitude, self.longitude)
            <= self.radius_meters
        )

    def distance_meters(self, latitude: float, longitude: float) -> float:
        return haversine_meters(latitude, longitude, self.latitude, self.longitude)


def _coerce_float(value: Any, field: str, zone_label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise GeofenceConfigError(
            f"zone {zone_label}: {field} must be numeric, got {type(value).__name__}"
        )
    return float(value)


def parse_zones(raw: Optional[str]) -> List[GeofenceZone]:
    """Parse ``GEOFENCE_ZONES_JSON`` into validated :class:`GeofenceZone` objects.

    An empty/absent value yields an empty list (no geofences configured). Any
    structural or range problem raises :class:`GeofenceConfigError` so the pod
    fails fast at startup.
    """

    if raw is None or not str(raw).strip():
        return []

    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise GeofenceConfigError(f"GEOFENCE_ZONES_JSON is not valid JSON: {exc}") from exc

    if not isinstance(data, list):
        raise GeofenceConfigError("GEOFENCE_ZONES_JSON must be a JSON array of zone objects")

    zones: List[GeofenceZone] = []
    seen_ids: set = set()
    for index, item in enumerate(data):
        label = f"[{index}]"
        if not isinstance(item, dict):
            raise GeofenceConfigError(f"zone {label} must be a JSON object")

        zone_id = str(item.get("id", "")).strip()
        if not zone_id:
            raise GeofenceConfigError(f"zone {label}: 'id' is required and must be non-empty")
        if zone_id in seen_ids:
            raise GeofenceConfigError(f"zone {label}: duplicate zone id {zone_id!r}")
        seen_ids.add(zone_id)

        if "latitude" not in item or "longitude" not in item:
            raise GeofenceConfigError(
                f"zone {zone_id!r}: 'latitude' and 'longitude' are required"
            )

        latitude = _coerce_float(item["latitude"], "latitude", repr(zone_id))
        longitude = _coerce_float(item["longitude"], "longitude", repr(zone_id))
        if not (-90.0 <= latitude <= 90.0):
            raise GeofenceConfigError(f"zone {zone_id!r}: latitude out of range (-90..90)")
        if not (-180.0 <= longitude <= 180.0):
            raise GeofenceConfigError(f"zone {zone_id!r}: longitude out of range (-180..180)")

        if "radius_meters" not in item:
            raise GeofenceConfigError(f"zone {zone_id!r}: 'radius_meters' is required")
        radius = _coerce_float(item["radius_meters"], "radius_meters", repr(zone_id))
        if radius <= 0:
            raise GeofenceConfigError(f"zone {zone_id!r}: radius_meters must be > 0")

        name = str(item.get("name", zone_id)).strip() or zone_id
        zones.append(
            GeofenceZone(
                id=zone_id,
                name=name,
                latitude=latitude,
                longitude=longitude,
                radius_meters=radius,
            )
        )

    return zones


class GeofenceIndex:
    """Spatial index over a set of circular zones.

    Membership is a linear scan — the zone count is small (tens), so this keeps
    the per-event cost bounded and allocation-light.
    """

    def __init__(self, zones: Optional[Iterable[GeofenceZone]] = None) -> None:
        self._zones: List[GeofenceZone] = list(zones or [])
        self._by_id: Dict[str, GeofenceZone] = {zone.id: zone for zone in self._zones}

    @property
    def zones(self) -> List[GeofenceZone]:
        return list(self._zones)

    def __len__(self) -> int:
        return len(self._zones)

    def zone(self, zone_id: str) -> Optional[GeofenceZone]:
        return self._by_id.get(zone_id)

    def membership(
        self, latitude: Optional[float], longitude: Optional[float]
    ) -> List[str]:
        """Return the ids of every zone containing the point.

        A missing coordinate yields an empty membership (the vehicle cannot be
        located, so it is not inside any geofence).
        """

        if latitude is None or longitude is None:
            return []
        return [
            zone.id
            for zone in self._zones
            if zone.contains(latitude, longitude)
        ]

    def is_inside_any(
        self,
        latitude: Optional[float],
        longitude: Optional[float],
        allowed_ids: Optional[Sequence[str]] = None,
    ) -> bool:
        """True when the point is inside at least one (optionally allowed) zone."""

        membership = self.membership(latitude, longitude)
        if allowed_ids:
            allowed = set(allowed_ids)
            return any(zone_id in allowed for zone_id in membership)
        return bool(membership)


def approved_membership(
    membership: Sequence[str], allowed_ids: Optional[Sequence[str]]
) -> List[str]:
    """Filter a membership list down to the approved zone ids.

    When ``allowed_ids`` is empty/absent every configured zone is treated as
    approved (the zones JSON is the source of truth for zone definitions).
    """

    if not allowed_ids:
        return list(membership)
    allowed = set(allowed_ids)
    return [zone_id for zone_id in membership if zone_id in allowed]
