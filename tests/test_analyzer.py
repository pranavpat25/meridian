import time
import uuid
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone

import pytest

from meridian import analyzer, live
from meridian.canonical import CanonicalEvent
from meridian.migrate import migrate
from tests.test_canonical import event_data
from tests.test_normalizer import RawMessage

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


class BusyConsumer:
    """Returns one message on every poll, and never an empty batch."""

    def __init__(self, age_seconds, assigned=True):
        self.age, self.assigned, self.polls = age_seconds, assigned, 0

    def subscribe(self, topics): ...
    def commit(self, offsets, asynchronous): ...
    def close(self): ...

    def assignment(self):
        return ["partition 0"] if self.assigned else []

    def consume(self, count, timeout):
        self.polls += 1
        time.sleep(0.01)
        if not self.assigned:
            return []
        message = RawMessage(b"{}")
        message.timestamp = lambda: (1, (time.time() - self.age) * 1000)
        return [message]


def stale_checks(monkeypatch, consumer):
    """Run the worker for 30 polls and count its checks for silent vehicles."""
    checks = []
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "unused")
    monkeypatch.setattr(analyzer, "STALE_CHECK_SECONDS", 0.05)
    monkeypatch.setattr(analyzer, "load_dotenv", lambda: None)
    monkeypatch.setattr(analyzer, "AdminClient", lambda config: None)
    monkeypatch.setattr(analyzer, "ensure_topic", lambda *args, **kwargs: None)
    monkeypatch.setattr(analyzer, "connect", nullcontext)
    monkeypatch.setattr(analyzer, "create_consumer", lambda *args, **kwargs: consumer)
    monkeypatch.setattr(analyzer, "stop_requested", lambda: lambda: consumer.polls >= 30)
    monkeypatch.setattr(analyzer, "analyze", lambda conn, events: None)
    monkeypatch.setattr(analyzer, "flag_stale", lambda conn, after: checks.append(after))
    analyzer.main()
    return len(checks)


def test_silence_is_checked_under_constant_traffic(monkeypatch):
    assert stale_checks(monkeypatch, BusyConsumer(age_seconds=0)) >= 2


def test_silence_is_not_checked_while_catching_up(monkeypatch):
    # A backlog would look like silence.
    assert stale_checks(monkeypatch, BusyConsumer(age_seconds=60)) == 0


def test_silence_is_not_checked_before_there_is_anything_to_read(monkeypatch):
    # After a restart, the backlog is not visible until partitions are assigned.
    assert stale_checks(monkeypatch, BusyConsumer(0, assigned=False)) == 0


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


def two_minutes_pass(conn):
    conn.execute("UPDATE vehicle_state SET updated_at = now() - interval '2 minutes'")


@pytest.mark.integration
def test_a_vehicle_that_reports_with_an_old_time_is_not_silent(db):
    analyzer.analyze(db, [event(240, speed_kmh=20)])  # its clock was briefly fast
    two_minutes_pass(db)
    late = event(5, speed_kmh=10, received_at=datetime.now(timezone.utc))
    analyzer.analyze(db, [late])
    assert analyzer.flag_stale(db, 60) == 0
    assert state(db)["speed_kmh"] == 20  # still the newest reading


@pytest.mark.integration
def test_only_newly_received_events_end_silence(db):
    analyzer.analyze(db, [event(240)])
    two_minutes_pass(db)
    assert analyzer.flag_stale(db, 60) == 1
    version = state(db)["version"]

    analyzer.analyze(db, [event(5)])  # redelivered or replayed: received long ago
    assert live.changed_since(db, version) == []

    analyzer.analyze(db, [event(5, received_at=datetime.now(timezone.utc))])
    [vehicle] = live.changed_since(db, version)  # so the map hears about it
    assert vehicle["stale"] is False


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
