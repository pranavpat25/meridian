import json

import pytest
from psycopg.types.json import Jsonb

from meridian import quarantine
from meridian.canonical import CanonicalEvent
from meridian.mappings import seed_mappings, seed_rows
from meridian.migrate import migrate
from meridian.stream import PublishError
from tests.test_normalizer import FakePublisher, RawMessage

HEADERS = [
    ("oem", b"acme"),
    ("received_at", b"2026-01-01T12:00:01+00:00"),
    ("reason", b"no mapping"),
    ("raw_topic", b"raw"),
    ("raw_partition", b"1"),
    ("raw_offset", b"42"),
]
PAYLOAD = json.dumps(
    {
        "vehicle": {"id": "A-1"},
        "msg": {"seq": 1, "time": "2026-01-01T12:00:00Z"},
        "position": {"latitude": 1, "longitude": 2, "headingDeg": 3},
        "motion": {"speedKmh": 4, "odometerKm": 5},
        "ev": {"batteryPct": 6, "motorTempC": 7},
        "status": {"ignition": True},
    }
).encode()


@pytest.fixture
def db(empty_db):
    migrate(empty_db)
    seed_mappings(empty_db)
    return empty_db


def parked(value=PAYLOAD, headers=HEADERS, offset=0):
    return RawMessage(value, headers=headers, offset=offset)


def add_mapping(conn, oem="acme", version=1):
    """Give acme the same format as Voltra."""
    spec = next(s for name, _, s in seed_rows() if name == "voltra")
    conn.execute(
        "INSERT INTO mappings (oem, version, spec) VALUES (%s, %s, %s)",
        (oem, version, Jsonb(spec)),
    )


def statuses(conn):
    return conn.execute("SELECT status FROM quarantine ORDER BY id").fetchall()


def test_row_keeps_the_payload_and_raw_location():
    row = quarantine.as_row(parked())
    assert row[0:3] == ("acme", PAYLOAD, "no mapping")
    assert row[4:] == ("raw", 1, 42)


def test_row_without_headers_or_value_is_still_storable():
    row = quarantine.as_row(RawMessage(None, headers=None, partition=2, offset=9))
    assert row[0:2] == ("unknown", b"")
    assert row[4:] == ("raw", 2, 9)


def test_row_text_has_no_nul_characters():
    headers = [("oem", b"a\x00b"), ("reason", b"bad\x00\xff")]
    row = quarantine.as_row(parked(headers=headers))
    assert row[0] == "ab" and "\x00" not in row[2]


@pytest.mark.integration
def test_storing_twice_keeps_one_row(db):
    assert quarantine.store(db, [parked()]) == 1
    assert quarantine.store(db, [parked()]) == 0


@pytest.mark.integration
def test_replay_waits_for_a_mapping_then_publishes_once(db):
    quarantine.store(db, [parked()])
    publisher = FakePublisher()
    assert quarantine.replay(db, publisher, "canon") == 0

    add_mapping(db)
    assert quarantine.replay(db, publisher, "canon") == 1
    assert quarantine.replay(db, publisher, "canon") == 0

    [out] = publisher.published
    event = CanonicalEvent.model_validate_json(out.value)
    assert (out.topic, out.key, event.oem) == ("canon", "A-1", "acme")
    assert event.received_at.isoformat() == "2026-01-01T12:00:01+00:00"
    assert statuses(db) == [("replayed",)]


@pytest.mark.integration
def test_unreadable_rows_stay_pending_and_are_not_retried_until_a_change(db):
    quarantine.store(db, [parked(b"torn{")])
    add_mapping(db)
    publisher = FakePublisher()
    assert quarantine.replay(db, publisher, "canon") == 0
    reason, tried = db.execute(
        "SELECT reason, tried_mapping_id FROM quarantine"
    ).fetchone()
    assert "JSONDecodeError" in reason and tried > 0
    assert statuses(db) == [("pending",)] and publisher.published == []


@pytest.mark.integration
def test_nothing_is_marked_replayed_if_publishing_fails(db):
    quarantine.store(db, [parked()])
    add_mapping(db)
    with pytest.raises(PublishError):
        quarantine.replay(db, FakePublisher(fail_topic="canon"), "canon")
    assert statuses(db) == [("pending",)]
