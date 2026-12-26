import uuid
from datetime import datetime, timedelta, timezone

import pytest

from meridian import analyzer, live
from meridian.canonical import CanonicalEvent
from meridian.migrate import migrate
from tests.test_canonical import event_data

START = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def event(second=0, **changes):
    return CanonicalEvent(
        **event_data(
            event_id=uuid.uuid4(), ts=START + timedelta(seconds=second), **changes
        )
    )


@pytest.fixture
def db(empty_db):
    migrate(empty_db)
    return empty_db


def state(conn):
    [row] = live.changed_since(conn, 0)
    return row


def test_an_event_without_position_keeps_the_last_one():
    first = analyzer.next_state(None, event())
    second = analyzer.next_state(first, event(5, lat=None, lon=None, speed_kmh=9))
    assert (second["lat"], second["speed_kmh"]) == (first["lat"], 9)
    assert second["position_ts"] == START


@pytest.mark.parametrize(
    "origin, allowed",
    [(None, True), ("http://127.0.0.1:8001", True), ("http://localhost:5173", True),
     ("http://evil.example", False), ("null", False)],
)
def test_only_local_pages_may_open_the_feed(origin, allowed):
    assert live.allowed_origin(origin) is allowed


@pytest.mark.integration
def test_latest_event_wins_whatever_the_order(db):
    analyzer.analyze(db, [event(10, speed_kmh=20), event(0, speed_kmh=10)])
    analyzer.analyze(db, [event(5, speed_kmh=15)])  # late arrival
    assert state(db)["speed_kmh"] == 20


@pytest.mark.integration
def test_redelivery_changes_nothing(db):
    batch = [event(0), event(5)]
    analyzer.analyze(db, batch)
    version = state(db)["version"]
    analyzer.analyze(db, batch)
    assert state(db)["version"] == version
    assert live.changed_since(db, version) == []


@pytest.mark.integration
def test_one_unstorable_event_does_not_block_the_others(db):
    analyzer.analyze(db, [event(vehicle_id="bad\x00"), event(vehicle_id="good")])
    assert [v["vehicle_id"] for v in live.changed_since(db, 0)] == ["good"]


@pytest.mark.integration
def test_websocket_sends_a_snapshot_then_changes(db, monkeypatch):
    from fastapi.testclient import TestClient

    from meridian import api
    from meridian.db import connect

    name = db.info.dbname
    monkeypatch.setattr(live, "connect", lambda: connect(name))
    analyzer.analyze(db, [event(0)])
    with TestClient(api.create_app()).websocket_connect("/ws/vehicles") as socket:
        assert len(socket.receive_json()["vehicles"]) == 1
        analyzer.analyze(db, [event(5, speed_kmh=33)])
        [vehicle] = socket.receive_json()["vehicles"]
        assert vehicle["speed_kmh"] == 33
