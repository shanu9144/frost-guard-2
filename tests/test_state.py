"""Unit tests for :mod:`src.state` — the in-memory incident state store.

Covers duplicate suppression + LRU eviction, out-of-order watermarks, incident
upsert/merge semantics and recovery closure. All pure in-memory; no I/O.
"""

from __future__ import annotations

import threading

import pytest

from src.models import Incident, IncidentType, RiskLevel
from src.state import IncidentStateStore


pytestmark = pytest.mark.unit


def make_incident(
    vehicle_id: str = "VEH-1",
    incident_type: IncidentType = IncidentType.REFRIGERATION_FAILURE,
    risk_level: RiskLevel = RiskLevel.HIGH,
    first_seen: float = 1.0,
    last_seen: float = 1.0,
    exposure: float = 0.0,
    evidence=None,
    event_ids=None,
    status: str = "OPEN",
) -> Incident:
    return Incident(
        incident_id=f"{incident_type.value}:{vehicle_id}",
        incident_type=incident_type,
        vehicle_id=vehicle_id,
        risk_level=risk_level,
        first_seen=first_seen,
        last_seen=last_seen,
        status=status,
        evidence=list(evidence or []),
        event_ids=list(event_ids or []),
        thermal_exposure=exposure,
    )


# --------------------------------------------------------------------------- #
# Duplicate suppression
# --------------------------------------------------------------------------- #
class TestDuplicateSuppression:
    def test_unseen_event_is_not_duplicate(self) -> None:
        store = IncidentStateStore()
        assert store.is_duplicate("evt-1") is False

    def test_marked_event_is_duplicate(self) -> None:
        store = IncidentStateStore()
        store.mark_seen("evt-1")
        assert store.is_duplicate("evt-1") is True

    def test_window_count_tracks_unique_ids(self) -> None:
        store = IncidentStateStore()
        store.mark_seen("a")
        store.mark_seen("b")
        store.mark_seen("a")
        assert store.duplicate_window_count() == 2

    def test_window_evicts_oldest_over_budget(self) -> None:
        store = IncidentStateStore(duplicate_window_size=2)
        store.mark_seen("a")
        store.mark_seen("b")
        store.mark_seen("c")
        assert store.duplicate_window_count() == 2
        assert store.is_duplicate("a") is False  # evicted
        assert store.is_duplicate("c") is True

    def test_duplicate_window_size_minimum_one(self) -> None:
        store = IncidentStateStore(duplicate_window_size=0)
        store.mark_seen("a")
        store.mark_seen("b")
        assert store.duplicate_window_count() == 1
        assert store.is_duplicate("b") is True


# --------------------------------------------------------------------------- #
# Ordering watermark
# --------------------------------------------------------------------------- #
class TestOrdering:
    def test_first_event_not_out_of_order(self) -> None:
        store = IncidentStateStore()
        assert store.observe_sequence("VEH-1", 1, 100.0) is False

    def test_increasing_sequence_is_in_order(self) -> None:
        store = IncidentStateStore()
        store.observe_sequence("VEH-1", 1, 100.0)
        assert store.observe_sequence("VEH-1", 2, 200.0) is False

    def test_regressed_sequence_is_out_of_order(self) -> None:
        store = IncidentStateStore()
        store.observe_sequence("VEH-1", 5, 500.0)
        assert store.observe_sequence("VEH-1", 4, 400.0) is True

    def test_equal_sequence_is_out_of_order(self) -> None:
        store = IncidentStateStore()
        store.observe_sequence("VEH-1", 5, 500.0)
        assert store.observe_sequence("VEH-1", 5, 500.0) is True

    def test_regressed_timestamp_is_out_of_order(self) -> None:
        store = IncidentStateStore()
        store.observe_sequence("VEH-1", 5, 500.0)
        assert store.observe_sequence("VEH-1", 6, 400.0) is True

    def test_watermark_moves_forward_only(self) -> None:
        store = IncidentStateStore()
        store.observe_sequence("VEH-1", 5, 500.0)
        store.observe_sequence("VEH-1", 2, 200.0)
        assert store.last_sequence("VEH-1") == 5

    def test_per_vehicle_watermarks_independent(self) -> None:
        store = IncidentStateStore()
        store.observe_sequence("VEH-1", 5, 500.0)
        assert store.observe_sequence("VEH-2", 1, 100.0) is False

    def test_unknown_vehicle_has_no_sequence(self) -> None:
        store = IncidentStateStore()
        assert store.last_sequence("VEH-X") is None


# --------------------------------------------------------------------------- #
# Incident upsert / merge
# --------------------------------------------------------------------------- #
class TestIncidentUpsert:
    def test_new_incident_stored(self) -> None:
        store = IncidentStateStore()
        stored = store.upsert_incident(make_incident())
        assert store.get_open_incident("VEH-1", IncidentType.REFRIGERATION_FAILURE) is stored

    def test_merge_extends_last_seen(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(last_seen=1.0))
        merged = store.upsert_incident(make_incident(last_seen=5.0))
        assert merged.last_seen == 5.0

    def test_merge_keeps_earliest_first_seen(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(first_seen=10.0))
        merged = store.upsert_incident(make_incident(first_seen=3.0))
        assert merged.first_seen == 3.0

    def test_merge_unions_evidence(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(evidence=["a"]))
        merged = store.upsert_incident(make_incident(evidence=["b"]))
        assert set(merged.evidence) == {"a", "b"}

    def test_merge_does_not_duplicate_evidence(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(evidence=["a"]))
        merged = store.upsert_incident(make_incident(evidence=["a"]))
        assert merged.evidence.count("a") == 1

    def test_merge_unions_event_ids(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(event_ids=["e1"]))
        merged = store.upsert_incident(make_incident(event_ids=["e2"]))
        assert set(merged.event_ids) == {"e1", "e2"}

    def test_merge_keeps_highest_risk(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(risk_level=RiskLevel.MEDIUM))
        merged = store.upsert_incident(make_incident(risk_level=RiskLevel.CRITICAL))
        assert merged.risk_level is RiskLevel.CRITICAL

    def test_merge_does_not_downgrade_risk(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(risk_level=RiskLevel.CRITICAL))
        merged = store.upsert_incident(make_incident(risk_level=RiskLevel.LOW))
        assert merged.risk_level is RiskLevel.CRITICAL

    def test_merge_never_rewinds_exposure(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(exposure=100.0))
        merged = store.upsert_incident(make_incident(exposure=50.0))
        assert merged.thermal_exposure == 100.0

    def test_distinct_vehicle_types_are_separate(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(vehicle_id="VEH-1"))
        store.upsert_incident(make_incident(vehicle_id="VEH-2"))
        assert len(store.all_incidents()) == 2


# --------------------------------------------------------------------------- #
# Recovery / closure
# --------------------------------------------------------------------------- #
class TestIncidentClosure:
    def test_close_open_incident_sets_recovered(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident())
        closed = store.close_incident("VEH-1", IncidentType.REFRIGERATION_FAILURE, 9.0)
        assert closed is not None
        assert closed.status == "RECOVERED"

    def test_close_extends_last_seen(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(last_seen=1.0))
        closed = store.close_incident("VEH-1", IncidentType.REFRIGERATION_FAILURE, 9.0)
        assert closed.last_seen == 9.0

    def test_close_missing_incident_returns_none(self) -> None:
        store = IncidentStateStore()
        assert store.close_incident("VEH-1", IncidentType.REFRIGERATION_FAILURE, 1.0) is None

    def test_closed_incident_not_open(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident())
        store.close_incident("VEH-1", IncidentType.REFRIGERATION_FAILURE, 9.0)
        assert store.get_open_incident("VEH-1", IncidentType.REFRIGERATION_FAILURE) is None
        assert store.open_incidents() == []

    def test_double_close_returns_none_second_time(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident())
        store.close_incident("VEH-1", IncidentType.REFRIGERATION_FAILURE, 9.0)
        assert store.close_incident("VEH-1", IncidentType.REFRIGERATION_FAILURE, 10.0) is None


# --------------------------------------------------------------------------- #
# Snapshot / reset / evidence
# --------------------------------------------------------------------------- #
class TestSnapshotAndReset:
    def test_snapshot_counts(self) -> None:
        store = IncidentStateStore()
        store.mark_seen("e1")
        store.observe_sequence("VEH-1", 1, 1.0)
        store.upsert_incident(make_incident())
        snap = store.snapshot()
        assert snap["tracked_vehicles"] == 1
        assert snap["tracked_states"] == 1
        assert snap["known_incidents"] == 1
        assert snap["open_incidents"] == 1
        assert snap["duplicate_window_count"] == 1
        assert snap["pending_count"] == 0

    def test_reset_clears_everything(self) -> None:
        store = IncidentStateStore()
        store.mark_seen("e1")
        store.observe_sequence("VEH-1", 1, 1.0)
        store.upsert_incident(make_incident())
        store.reset()
        assert store.all_incidents() == []
        assert store.duplicate_window_count() == 0
        assert store.last_sequence("VEH-1") is None

    def test_evidence_for_vehicle(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(evidence=["x"], vehicle_id="VEH-1"))
        assert "x" in list(store.evidence_for("VEH-1"))


# --------------------------------------------------------------------------- #
# Thread safety
# --------------------------------------------------------------------------- #
class TestThreadSafety:
    def test_concurrent_mark_seen_is_consistent(self) -> None:
        store = IncidentStateStore(duplicate_window_size=10000)

        def worker(start: int) -> None:
            for i in range(start, start + 200):
                store.mark_seen(f"evt-{i}")

        threads = [threading.Thread(target=worker, args=(n * 200,)) for n in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert store.duplicate_window_count() == 1000


# --------------------------------------------------------------------------- #
# Two-phase (deferred) suppression
# --------------------------------------------------------------------------- #
class TestTwoPhaseSuppression:
    def test_deferred_event_is_duplicate_but_not_committed(self) -> None:
        store = IncidentStateStore()
        store.defer_suppression("evt-1")
        assert store.is_duplicate("evt-1") is True
        assert store.is_committed("evt-1") is False
        assert store.pending_count() == 1

    def test_commit_promotes_pending_to_seen(self) -> None:
        store = IncidentStateStore()
        store.defer_suppression("evt-1")
        store.commit_suppression("evt-1")
        assert store.is_committed("evt-1") is True
        assert store.pending_count() == 0
        assert store.duplicate_window_count() == 1

    def test_rollback_drops_pending_so_event_reprocesses(self) -> None:
        store = IncidentStateStore()
        store.defer_suppression("evt-1")
        store.rollback_suppression("evt-1")
        assert store.is_duplicate("evt-1") is False
        assert store.is_committed("evt-1") is False
        assert store.pending_count() == 0

    def test_commit_after_defer_does_not_double_count(self) -> None:
        store = IncidentStateStore()
        store.defer_suppression("evt-1")
        store.commit_suppression("evt-1")
        store.commit_suppression("evt-1")
        assert store.duplicate_window_count() == 1

    def test_defer_of_already_seen_is_noop(self) -> None:
        store = IncidentStateStore()
        store.mark_seen("evt-1")
        store.defer_suppression("evt-1")
        assert store.pending_count() == 0
        assert store.is_committed("evt-1") is True

    def test_pending_window_bounded(self) -> None:
        store = IncidentStateStore(duplicate_window_size=2)
        for i in range(5):
            store.defer_suppression(f"evt-{i}")
        assert store.pending_count() == 2
        assert store.is_duplicate("evt-4") is True
        assert store.is_duplicate("evt-0") is False


# --------------------------------------------------------------------------- #
# Per-vehicle + per-shipment state separation
# --------------------------------------------------------------------------- #
class TestPerShipmentState:
    def test_sequences_tracked_separately_per_shipment(self) -> None:
        store = IncidentStateStore()
        store.observe_sequence("VEH-1", 10, 100.0, "SHP-A")
        # Same vehicle, different shipment: a lower sequence is NOT out of order.
        assert store.observe_sequence("VEH-1", 1, 50.0, "SHP-B") is False

    def test_out_of_order_detected_within_same_shipment(self) -> None:
        store = IncidentStateStore()
        store.observe_sequence("VEH-1", 10, 100.0, "SHP-A")
        assert store.observe_sequence("VEH-1", 9, 90.0, "SHP-A") is True

    def test_last_sequence_scoped_to_shipment(self) -> None:
        store = IncidentStateStore()
        store.observe_sequence("VEH-1", 10, 100.0, "SHP-A")
        assert store.last_sequence("VEH-1", "SHP-A") == 10
        assert store.last_sequence("VEH-1", "SHP-B") is None

    def test_incidents_separate_per_shipment(self) -> None:
        store = IncidentStateStore()
        store.upsert_incident(make_incident(vehicle_id="VEH-1"))
        other = make_incident(vehicle_id="VEH-1")
        other.shipment_id = "SHP-X"
        store.upsert_incident(other)
        assert len(store.all_incidents()) == 2

    def test_open_incident_types_scoped_by_shipment(self) -> None:
        store = IncidentStateStore()
        a = make_incident(vehicle_id="VEH-1", incident_type=IncidentType.REFRIGERATION_FAILURE)
        a.shipment_id = "SHP-A"
        store.upsert_incident(a)
        assert store.open_incident_types("VEH-1", "SHP-A") == ["REFRIGERATION_FAILURE"]
        assert store.open_incident_types("VEH-1", "SHP-B") == []


# --------------------------------------------------------------------------- #
# Recovery cooldown
# --------------------------------------------------------------------------- #
class TestRecoveryCooldown:
    def test_nominal_since_retains_first_timestamp(self) -> None:
        store = IncidentStateStore()
        store.note_nominal("VEH-1", "SHP-A", 100.0)
        store.note_nominal("VEH-1", "SHP-A", 200.0)
        assert store.nominal_since("VEH-1", "SHP-A") == 100.0

    def test_breach_resets_nominal_streak(self) -> None:
        store = IncidentStateStore()
        store.note_nominal("VEH-1", "SHP-A", 100.0)
        store.note_breach("VEH-1", "SHP-A")
        assert store.nominal_since("VEH-1", "SHP-A") is None

    def test_cooldown_not_elapsed_before_window(self) -> None:
        store = IncidentStateStore()
        store.note_nominal("VEH-1", "SHP-A", 100.0)
        assert store.cooldown_elapsed("VEH-1", "SHP-A", 150.0, 120.0) is False

    def test_cooldown_elapsed_after_window(self) -> None:
        store = IncidentStateStore()
        store.note_nominal("VEH-1", "SHP-A", 100.0)
        assert store.cooldown_elapsed("VEH-1", "SHP-A", 230.0, 120.0) is True

    def test_cooldown_elapsed_exactly_at_boundary(self) -> None:
        store = IncidentStateStore()
        store.note_nominal("VEH-1", "SHP-A", 100.0)
        assert store.cooldown_elapsed("VEH-1", "SHP-A", 220.0, 120.0) is True

    def test_cooldown_false_when_no_nominal_recorded(self) -> None:
        store = IncidentStateStore()
        assert store.cooldown_elapsed("VEH-1", "SHP-A", 999.0, 120.0) is False
