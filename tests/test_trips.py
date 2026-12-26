import uuid
from datetime import datetime, timedelta, timezone

import pytest

from meridian import writer
from meridian.canonical import CanonicalEvent
from meridian.migrate import migrate
from meridian.trips import trips
from tests.test_canonical import event_data

pytestmark = pytest.mark.integration
START = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def event(second, **changes):
    """Drive north 0.001 degree (about 111 m) every 10 seconds."""
    data = event_data(
        event_id=uuid.uuid4(),
        idempotency_key=f"k{second}",
        ts=START + timedelta(seconds=second),
        lat=12.0 + second / 10_000,
        speed_kmh=40,
    )
    return CanonicalEvent(**{**data, **changes})


@pytest.fixture
def db(empty_db):
    migrate(empty_db)
    return empty_db


def found(conn, events):
    writer.insert_events(conn, events)
    return trips(conn, "voltra", "v1", START - timedelta(hours=1))


def test_one_trip_has_distance_and_duration(db):
    [trip] = found(db, [event(s) for s in (0, 10, 20)])
    assert trip["duration_seconds"] == 20
    assert trip["distance_km"] == pytest.approx(0.221, abs=0.002)
    assert (trip["start_lat"], trip["end_lat"]) == pytest.approx((12.0, 12.002))


def test_a_long_gap_starts_a_new_trip(db):
    result = found(db, [event(s) for s in (0, 10, 1000, 1010)])
    assert [t["duration_seconds"] for t in result] == [10, 10]
    assert result[0]["start"] > result[1]["start"]  # newest first


def test_parked_points_and_single_points_are_not_trips(db):
    parked = [event(0, speed_kmh=0), event(10, speed_kmh=0.5),
              event(20, ignition_on=False), event(1000)]
    assert found(db, parked) == []


def test_other_vehicles_are_separate(db):
    result = found(db, [event(0), event(10), event(5, vehicle_id="v2")])
    assert len(result) == 1


def test_one_vehicle_history_is_indexed(db):
    [definition] = db.execute(
        "SELECT indexdef FROM pg_indexes WHERE indexname = 'canonical_events_vehicle'"
    ).fetchone()
    assert "(oem, vehicle_id, ts DESC)" in definition
