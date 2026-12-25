import json
import os
import uuid

import psycopg
import pytest
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv

from meridian import writer
from meridian.canonical import CanonicalEvent
from meridian.db import connect
from meridian.migrate import migrate
from meridian.stream import (
    OutgoingMessage,
    Publisher,
    PublishError,
    create_consumer,
    create_producer,
    ensure_topic,
)
from tests.test_canonical import event_data
from tests.test_ingest import read
from tests.test_normalizer import FakeConsumer, FakePublisher, RawMessage


def event(number=1, **changes):
    return CanonicalEvent(
        **event_data(idempotency_key=f"key-{number}", event_id=uuid.uuid4(), **changes)
    )


def message(item, offset=0):
    value = item if isinstance(item, bytes) else item.model_dump_json().encode()
    return RawMessage(value, headers=[], partition=0, offset=offset)


def count(conn):
    return conn.execute("SELECT count(*) FROM canonical_events").fetchone()[0]


# Events that pass the model but that PostgreSQL can never store.
UNSTORABLE = {
    "nul-character": {"vehicle_id": "v\x001"},
    "too-big-for-real": {"speed_kmh": 1e39},
    "key-too-long-to-index": {
        "idempotency_key": "".join(uuid.uuid4().hex for _ in range(300))
    },
}


# --- without Docker ---------------------------------------------------------


def test_offsets_are_committed_after_the_database(monkeypatch):
    order = []
    monkeypatch.setattr(
        writer, "insert_events", lambda conn, events: order.append("db") or (1, [])
    )
    consumer = FakeConsumer()
    monkeypatch.setattr(consumer, "commit", lambda **_: order.append("offsets"))
    writer.process_batch(consumer, FakePublisher(), None, [message(event())], "rej")
    assert order == ["db", "offsets"]


def test_no_commit_if_the_database_is_down(monkeypatch):
    def down(conn, events):
        raise psycopg.OperationalError("connection refused")

    monkeypatch.setattr(writer, "insert_events", down)
    consumer, publisher = FakeConsumer(), FakePublisher()
    with pytest.raises(psycopg.OperationalError):
        writer.process_batch(consumer, publisher, None, [message(event())], "rej")
    assert consumer.committed == {} and publisher.published == []


def test_no_commit_if_publishing_a_rejected_event_fails(monkeypatch):
    monkeypatch.setattr(writer, "insert_events", lambda conn, events: (0, []))
    consumer = FakeConsumer()
    with pytest.raises(PublishError):
        writer.process_batch(
            consumer, FakePublisher(fail_topic="rej"), None, [message(b"bad")], "rej"
        )
    assert consumer.committed == {}


@pytest.mark.parametrize("value", [b"not json", b'{"oem": "voltra"}', None])
def test_unreadable_message_is_rejected_with_its_location(monkeypatch, value):
    monkeypatch.setattr(writer, "insert_events", lambda conn, events: (0, []))
    consumer, publisher = FakeConsumer(), FakePublisher()
    bad = RawMessage(value, headers=[], partition=0, offset=4)
    writer.process_batch(consumer, publisher, None, [bad], "rej")
    [out] = publisher.published
    headers = dict(out.headers)
    assert (out.topic, out.value) == ("rej", value)
    assert b"ValidationError" in headers["reason"]
    assert (headers["source_partition"], headers["source_offset"]) == ("0", "4")
    assert consumer.committed == {0: 5}


# --- with PostgreSQL --------------------------------------------------------


@pytest.fixture
def db(empty_db):
    migrate(empty_db)
    return empty_db


@pytest.mark.integration
def test_batch_is_stored_and_repeats_are_ignored(db):
    events = [event(n) for n in range(5)]
    assert writer.insert_events(db, events) == (5, [])
    assert writer.insert_events(db, events) == (0, [])
    assert writer.insert_events(db, [event(9), event(9)])[0] == 1
    assert count(db) == 6


@pytest.mark.integration
@pytest.mark.parametrize("changes", UNSTORABLE.values(), ids=UNSTORABLE.keys())
def test_one_unstorable_event_does_not_block_the_others(db, changes):
    bad = CanonicalEvent(**event_data(**changes))
    consumer, publisher = FakeConsumer(), FakePublisher()
    batch = [message(event(1), 0), message(bad, 1), message(event(2), 2)]

    assert writer.process_batch(consumer, publisher, db, batch, "rej") == 2

    assert count(db) == 2
    [out] = publisher.published
    assert out.value == batch[1].value()
    assert dict(out.headers)["source_offset"] == "1"
    assert consumer.committed == {0: 3}


@pytest.mark.integration
def test_other_database_errors_reject_nothing(empty_db):
    # No migration, so the table is missing: not the fault of any event.
    consumer, publisher = FakeConsumer(), FakePublisher()
    with pytest.raises(psycopg.errors.UndefinedTable):
        writer.process_batch(consumer, publisher, empty_db, [message(event())], "r")
    assert consumer.committed == {} and publisher.published == []


# --- with Redpanda and PostgreSQL -------------------------------------------


@pytest.fixture
def topics():
    """Temporary canonical and rejected topics, and the server address."""
    load_dotenv()
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    admin = AdminClient({"bootstrap.servers": servers})
    names = [f"test-{n}-{uuid.uuid4().hex}" for n in ("canon", "rej")]
    for name in names:
        ensure_topic(admin, name, keep_forever=False)
    yield servers, *names
    for future in admin.delete_topics(names).values():
        future.result(timeout=10)


def consume_and_write(servers, topic, rejected, group, conn, expected):
    consumer = create_consumer(servers, group)
    consumer.subscribe([topic])
    try:
        messages = []
        for _ in range(20):
            messages += consumer.consume(expected - len(messages), timeout=1)
            if len(messages) == expected:
                break
        assert len(messages) == expected
        publisher = Publisher(create_producer(servers))
        return writer.process_batch(consumer, publisher, conn, messages, rejected)
    finally:
        consumer.close()


def publish(servers, topic, events):
    Publisher(create_producer(servers)).publish(
        [OutgoingMessage(topic, e.model_dump_json().encode(), []) for e in events]
    )


@pytest.mark.integration
def test_delivering_events_twice_does_not_change_the_row_count(db, topics):
    servers, topic, rejected = topics
    events = [event(n) for n in range(10)]
    publish(servers, topic, events)
    assert consume_and_write(servers, topic, rejected, "a", db, 10) == 10

    # A second group rereads everything, and the events are also sent again.
    assert consume_and_write(servers, topic, rejected, "b", db, 10) == 0
    publish(servers, topic, events)
    assert consume_and_write(servers, topic, rejected, "a", db, 10) == 0
    assert count(db) == 10


@pytest.mark.integration
def test_events_survive_a_lost_database_connection(db, topics):
    servers, topic, rejected = topics
    publish(servers, topic, [event(1), event(2)])
    dbname = db.info.dbname

    broken = connect(dbname)
    db.execute("SELECT pg_terminate_backend(%s)", [broken.info.backend_pid])
    with pytest.raises(psycopg.OperationalError):
        consume_and_write(servers, topic, rejected, "g", broken, 2)
    assert count(db) == 0

    # Same group, new connection: nothing was committed, so both come again.
    with connect(dbname) as fresh:
        assert consume_and_write(servers, topic, rejected, "g", fresh, 2) == 2
    assert count(db) == 2
