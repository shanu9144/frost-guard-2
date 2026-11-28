"""Unit tests for :mod:`src.geofence` — Haversine distance and circular zones.

Covers the great-circle distance maths, per-zone containment, configuration
parsing/validation (``GEOFENCE_ZONES_JSON``) and the spatial index
(``membership`` / ``is_inside_any``). Everything here is pure — no I/O.
"""

from __future__ import annotations

import json

import pytest

from src.geofence import (
    EARTH_RADIUS_METERS,
    GeofenceConfigError,
    GeofenceIndex,
    GeofenceZone,
    haversine_meters,
    parse_zones,
)


pytestmark = pytest.mark.unit


# --------------------------------------------------------------------------- #
# haversine_meters
# --------------------------------------------------------------------------- #
class TestHaversine:
    def test_identical_points_are_zero(self) -> None:
        assert haversine_meters(12.9, 77.6, 12.9, 77.6) == pytest.approx(0.0, abs=1e-6)

    def test_one_degree_latitude_is_about_111km(self) -> None:
        # 1 degree of latitude ≈ 111.19 km on the mean sphere.
        distance = haversine_meters(0.0, 0.0, 1.0, 0.0)
        assert distance == pytest.approx(111_195, rel=0.01)

    def test_one_degree_longitude_at_equator_matches_latitude(self) -> None:
        lat_deg = haversine_meters(0.0, 0.0, 1.0, 0.0)
        lon_deg = haversine_meters(0.0, 0.0, 0.0, 1.0)
        assert lon_deg == pytest.approx(lat_deg, rel=1e-6)

    def test_longitude_shrinks_with_latitude(self) -> None:
        at_equator = haversine_meters(0.0, 0.0, 0.0, 1.0)
        at_sixty = haversine_meters(60.0, 0.0, 60.0, 1.0)
        assert at_sixty < at_equator

    def test_symmetry(self) -> None:
        forward = haversine_meters(12.9, 77.6, 13.0, 77.7)
        reverse = haversine_meters(13.0, 77.7, 12.9, 77.6)
        assert forward == pytest.approx(reverse, rel=1e-9)

    def test_antipodal_points_are_half_circumference(self) -> None:
        distance = haversine_meters(0.0, 0.0, 0.0, 180.0)
        assert distance == pytest.approx(3.141592653589793 * EARTH_RADIUS_METERS, rel=1e-9)


# --------------------------------------------------------------------------- #
# GeofenceZone
# --------------------------------------------------------------------------- #
class TestGeofenceZone:
    def _zone(self, radius: float = 1000.0) -> GeofenceZone:
        return GeofenceZone(
            id="GF-DEPOT", name="Depot", latitude=12.9, longitude=77.6, radius_meters=radius
        )

    def test_center_is_contained(self) -> None:
        assert self._zone().contains(12.9, 77.6) is True

    def test_nearby_point_within_radius_is_contained(self) -> None:
        # ~111 m north of center, radius 1000 m.
        assert self._zone().contains(12.901, 77.6) is True

    def test_far_point_outside_radius_is_not_contained(self) -> None:
        assert self._zone().contains(13.5, 77.6) is False

    def test_boundary_point_is_contained(self) -> None:
        # A point exactly one radius away is contained (contains uses <=).
        zone = GeofenceZone("Z", "z", 0.0, 0.0, haversine_meters(0.0, 0.0, 1.0, 0.0))
        assert zone.contains(1.0, 0.0) is True

    def test_distance_meters_matches_haversine(self) -> None:
        zone = self._zone()
        assert zone.distance_meters(12.9, 77.6) == pytest.approx(0.0, abs=1e-6)
        assert zone.distance_meters(13.0, 77.6) == pytest.approx(
            haversine_meters(13.0, 77.6, 12.9, 77.6)
        )

    def test_zone_is_frozen(self) -> None:
        zone = self._zone()
        with pytest.raises(Exception):
            zone.radius_meters = 5.0  # type: ignore[misc]


# --------------------------------------------------------------------------- #
# parse_zones
# --------------------------------------------------------------------------- #
class TestParseZones:
    def test_none_and_empty_yield_no_zones(self) -> None:
        assert parse_zones(None) == []
        assert parse_zones("") == []
        assert parse_zones("   ") == []

    def test_valid_json_parses_all_fields(self) -> None:
        raw = json.dumps(
            [
                {"id": "GF-A", "name": "Alpha", "latitude": 12.9, "longitude": 77.6,
                 "radius_meters": 500},
                {"id": "GF-B", "latitude": 13.0, "longitude": 77.7, "radius_meters": 250},
            ]
        )
        zones = parse_zones(raw)
        assert len(zones) == 2
        assert zones[0].id == "GF-A"
        assert zones[0].name == "Alpha"
        assert zones[1].name == "GF-B"  # defaults to id when name absent

    def test_invalid_json_raises(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones("{ not json")

    def test_non_array_raises(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps({"id": "GF-A"}))

    def test_non_object_item_raises(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps([123]))

    def test_missing_id_raises(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps([{"latitude": 1.0, "longitude": 2.0, "radius_meters": 10}]))

    def test_duplicate_id_raises(self) -> None:
        raw = json.dumps(
            [
                {"id": "GF-A", "latitude": 1.0, "longitude": 2.0, "radius_meters": 10},
                {"id": "GF-A", "latitude": 3.0, "longitude": 4.0, "radius_meters": 10},
            ]
        )
        with pytest.raises(GeofenceConfigError):
            parse_zones(raw)

    def test_missing_coordinates_raise(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps([{"id": "GF-A", "radius_meters": 10}]))

    def test_latitude_out_of_range_raises(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps([{"id": "GF-A", "latitude": 95.0, "longitude": 0.0,
                                     "radius_meters": 10}]))

    def test_longitude_out_of_range_raises(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps([{"id": "GF-A", "latitude": 0.0, "longitude": 200.0,
                                     "radius_meters": 10}]))

    def test_missing_radius_raises(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps([{"id": "GF-A", "latitude": 0.0, "longitude": 0.0}]))

    def test_non_positive_radius_raises(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps([{"id": "GF-A", "latitude": 0.0, "longitude": 0.0,
                                     "radius_meters": 0}]))

    def test_boolean_coordinate_rejected(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps([{"id": "GF-A", "latitude": True, "longitude": 0.0,
                                     "radius_meters": 10}]))

    def test_non_numeric_coordinate_rejected(self) -> None:
        with pytest.raises(GeofenceConfigError):
            parse_zones(json.dumps([{"id": "GF-A", "latitude": "north", "longitude": 0.0,
                                     "radius_meters": 10}]))


# --------------------------------------------------------------------------- #
# GeofenceIndex
# --------------------------------------------------------------------------- #
class TestGeofenceIndex:
    def _index(self) -> GeofenceIndex:
        return GeofenceIndex(
            [
                GeofenceZone("GF-DEPOT", "Depot", 12.9, 77.6, 1000.0),
                GeofenceZone("GF-CORRIDOR", "Corridor", 12.9, 77.6, 5000.0),
                GeofenceZone("GF-FAR", "Far", 40.0, -74.0, 1000.0),
            ]
        )

    def test_len_and_zones(self) -> None:
        index = self._index()
        assert len(index) == 3
        assert len(index.zones) == 3

    def test_zone_lookup_by_id(self) -> None:
        index = self._index()
        assert index.zone("GF-DEPOT").id == "GF-DEPOT"
        assert index.zone("NOPE") is None

    def test_membership_returns_all_containing_zones(self) -> None:
        # Center point is inside both DEPOT and CORRIDOR.
        membership = self._index().membership(12.9, 77.6)
        assert set(membership) == {"GF-DEPOT", "GF-CORRIDOR"}

    def test_membership_empty_when_none_contain(self) -> None:
        assert self._index().membership(0.0, 0.0) == []

    def test_membership_missing_coordinate_is_empty(self) -> None:
        assert self._index().membership(None, 77.6) == []
        assert self._index().membership(12.9, None) == []

    def test_is_inside_any_true(self) -> None:
        assert self._index().is_inside_any(12.9, 77.6) is True

    def test_is_inside_any_false(self) -> None:
        assert self._index().is_inside_any(0.0, 0.0) is False

    def test_is_inside_any_respects_allowed_filter(self) -> None:
        index = self._index()
        # Inside DEPOT/CORRIDOR but only FAR is allowed -> False.
        assert index.is_inside_any(12.9, 77.6, allowed_ids=["GF-FAR"]) is False
        assert index.is_inside_any(12.9, 77.6, allowed_ids=["GF-DEPOT"]) is True

    def test_empty_index(self) -> None:
        index = GeofenceIndex()
        assert len(index) == 0
        assert index.membership(12.9, 77.6) == []
        assert index.is_inside_any(12.9, 77.6) is False
