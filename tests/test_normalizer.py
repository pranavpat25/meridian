import json
import os
import uuid
from datetime import datetime, timezone

import pytest
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv

from meridian import normalizer
from meridian.canonical import CanonicalEvent, make_idempotency_key
from meridian.mappings import build_adapters, seed_rows
from meridian.normalizer import Topics, convert, create_consumer, process_batch
from meridian.stream import (
    OutgoingMessage,
    Publisher,
    PublishError,
    create_producer,
    ensure_topic,
)
from simulators.voltra import simulate
from tests.test_ingest import read

TOPICS = Topics("raw", "canonical", "quarantine")
START = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
HEADERS = [("oem", b"voltra"), ("received_at", b"2026-01-01T12:00:01+00:00")]


@pytest.fixture(autouse=True)
def mappings(monkeypatch):
    """The shipped mappings, as the worker would load them from the database."""
    monkeypatch.setattr(normalizer, "ADAPTERS", build_adapters(seed_rows()))


class RawMessage:
    """Stands in for a confluent_kafka Message."""

    def __init__(self, value, headers=HEADERS, partition=2, offset=7, error=None):
        self._value, self._headers = value, headers
        self._partition, self._offset, self._error = partition, offset, error

    def value(self):
        return self._value

    def headers(self):
        return self._headers

    def topic(self):
        return "raw"

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def error(self):
        return self._error


class FakeConsumer:
    def __init__(self):
        self.committed = {}

    def commit(self, offsets, asynchronous):
        assert asynchronous is False
        self.committed.update({o.partition: o.offset for o in offsets})


class FakePublisher:
    """Fails if asked to publish to fail_topic."""

    def __init__(self, fail_topic=None):
        self.fail_topic = fail_topic
        self.published = []

    def publish(self, messages):
        if any(m.topic == self.fail_topic for m in messages):
            raise PublishError("down")
        self.published.extend(messages)


def payload(**changes):
    """A simulator payload; changes replace whole top-level sections."""
    return {**next(simulate(1, 1, 5, 1, START)), **changes}


def raw(data, **kwargs):
    return RawMessage(json.dumps(data).encode(), **kwargs)


def reason_of(message):
    assert message.topic == "quarantine"
    return dict(message.headers)["reason"].decode()


def test_every_field_is_mapped():
    source = payload()
    out = convert(raw(source), TOPICS)
    assert (out.topic, out.key) == ("canonical", "VLT-001")
    event = CanonicalEvent.model_validate_json(out.value).model_dump()
    del event["event_id"]
    assert event == {
        "idempotency_key": '["voltra","VLT-001","2026-01-01T12:00:00+00:00",1]',
        "oem": "voltra",
        "vehicle_id": "VLT-001",
        "ts": START,
        "lat": source["position"]["latitude"],
        "lon": source["position"]["longitude"],
        "speed_kmh": source["motion"]["speedKmh"],
        "heading_deg": source["position"]["headingDeg"],
        "odometer_km": source["motion"]["odometerKm"],
        "fuel_pct": None,
        "battery_pct": source["ev"]["batteryPct"],
        "engine_temp_c": source["ev"]["motorTempC"],
        "ignition_on": True,
        "mapping_version": 1,
        "received_at": datetime(2026, 1, 1, 12, 0, 1, tzinfo=timezone.utc),
    }


def test_retry_gives_same_key_and_id():
    later = [HEADERS[0], ("received_at", b"2026-01-01T13:00:00+00:00")]
    first = json.loads(convert(raw(payload()), TOPICS).value)
    retry = json.loads(convert(raw(payload(), headers=later, offset=99), TOPICS).value)
    assert first["received_at"] != retry["received_at"]
    assert first["idempotency_key"] == retry["idempotency_key"]
    assert first["event_id"] == retry["event_id"]


def test_keys_cannot_collide():
    assert make_idempotency_key("a", 'b","c', START, 1) != make_idempotency_key(
        'a","b', "c", START, 1
    )


def test_null_reading_is_accepted():
    data = payload(ev={"batteryPct": None, "motorTempC": 30})
    assert json.loads(convert(raw(data), TOPICS).value)["battery_pct"] is None


def message_with(section, **changes):
    return raw(payload(**{section: {**payload()[section], **changes}}))


@pytest.mark.parametrize(
    "message, expected",
    [
        (RawMessage(b"not json"), "JSONDecodeError"),
        (RawMessage(b"\xff\xfe\xfa"), "UnicodeDecodeError"),
        (RawMessage(b"[1, 2]"), "TypeError"),
        (RawMessage(None), "TypeError"),
        (RawMessage(b"[" * 200_000), "RecursionError"),
        (raw(payload(motion={"speed": 5})), "KeyError: 'speedKmh'"),
        (message_with("position", latitude=95), "lat: "),
        (message_with("position", latitude=None), "lat and lon"),
        (message_with("msg", time="2026-01-01T12:00:00"), "timezone"),
        (message_with("msg", time="x" * 100_000), "ValueError"),
        (message_with("msg", seq=None), "sequence"),
        (message_with("vehicle", id="x" * 100_000), "longer than"),
        (raw(payload(), headers=[("oem", b"mystery"), HEADERS[1]]), "no mapping"),
        (raw(payload(), headers=None), "KeyError: 'oem'"),
    ],
    ids=[
        "not-json",
        "not-text",
        "wrong-shape",
        "no-value",
        "deeply-nested",
        "missing-field",
        "impossible-value",
        "half-position",
        "no-timezone",
        "huge-time",
        "no-sequence",
        "huge-id",
        "unknown-oem",
        "no-headers",
    ],
)
def test_bad_payload_is_quarantined(message, expected):
    out = convert(message, TOPICS)
    reason = reason_of(out)
    assert expected in reason
    assert len(reason) <= normalizer.MAX_REASON_CHARS
    assert out.value == message.value()


def test_unexpected_adapter_error_is_quarantined(monkeypatch):
    def broken(value, received_at):
        raise ZeroDivisionError("bug in the adapter")

    monkeypatch.setitem(normalizer.ADAPTERS, "voltra", broken)
    out = convert(raw(payload()), TOPICS)
    assert reason_of(out) == "ZeroDivisionError: bug in the adapter"


def test_quarantine_keeps_original_headers_and_location():
    out = convert(RawMessage(b"bad", partition=2, offset=7), TOPICS)
    headers = dict(out.headers)
    del headers["reason"]
    assert headers == {
        **dict(HEADERS),
        "raw_topic": "raw",
        "raw_partition": "2",
        "raw_offset": "7",
    }


def test_offsets_are_committed_after_publishing():
    consumer, publisher = FakeConsumer(), FakePublisher()
    batch = [
        raw(payload(), partition=0, offset=3),
        RawMessage(b"bad", partition=0, offset=4),
        raw(payload(), partition=1, offset=9),
    ]
    process_batch(consumer, publisher, batch, TOPICS)
    assert [m.topic for m in publisher.published] == [
        "canonical",
        "quarantine",
        "canonical",
    ]
    assert consumer.committed == {0: 5, 1: 10}


@pytest.mark.parametrize(
    "topic, message",
    [("quarantine", RawMessage(b"bad")), ("canonical", raw(payload()))],
    ids=["quarantine", "canonical"],
)
def test_no_commit_if_publishing_fails(topic, message):
    consumer = FakeConsumer()
    with pytest.raises(PublishError):
        process_batch(consumer, FakePublisher(fail_topic=topic), [message], TOPICS)
    assert consumer.committed == {}


def test_stream_error_stops_the_worker():
    consumer, publisher = FakeConsumer(), FakePublisher()
    broken = RawMessage(None, error=KafkaError(KafkaError._FAIL))
    with pytest.raises(KafkaException):
        process_batch(consumer, publisher, [broken], TOPICS)
    assert publisher.published == [] and consumer.committed == {}


@pytest.fixture
def live():
    """Temporary topics on the real Redpanda, and its address."""
    load_dotenv()
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    admin = AdminClient({"bootstrap.servers": servers})
    suffix = uuid.uuid4().hex
    topics = Topics(*(f"test-{n}-{suffix}" for n in ("raw", "canon", "quar")))
    names = [topics.raw, topics.canonical, topics.quarantine]
    for name in names:
        ensure_topic(admin, name, keep_forever=False)
    yield servers, topics
    for future in admin.delete_topics(names).values():
        future.result(timeout=10)


def consume_and_process(servers, topics, group, count, publisher):
    """Join the group, read count messages and process them as one batch."""
    consumer = create_consumer(servers, group)
    consumer.subscribe([topics.raw])
    try:
        messages = []
        for _ in range(20):
            messages += consumer.consume(count - len(messages), timeout=1)
            if len(messages) == count:
                break
        assert len(messages) == count
        process_batch(consumer, publisher, messages, topics)
    finally:
        consumer.close()


@pytest.mark.integration
def test_failed_quarantine_publish_is_retried_without_loss(live):
    servers, topics = live
    publisher = Publisher(create_producer(servers))
    # The bad one is as large as ingest allows, so it must still fit once the
    # quarantine headers are added.
    good, bad = json.dumps(payload()).encode(), b"x" * 1_000_000
    publisher.publish([OutgoingMessage(topics.raw, v, HEADERS) for v in (good, bad)])

    failing = FakePublisher(fail_topic=topics.quarantine)
    with pytest.raises(PublishError):
        consume_and_process(servers, topics, "g", 2, failing)

    # Same group: it sees both again only because nothing was committed.
    consume_and_process(servers, topics, "g", 2, publisher)

    [event] = read(topics.canonical, 1)
    assert event.key() == b"VLT-001"
    [parked] = read(topics.quarantine, 1)
    assert parked.value() == bad
    headers = dict(parked.headers())
    assert headers["raw_topic"].decode() == topics.raw
    [original] = [m for m in read(topics.raw, 2) if m.value() == bad]
    assert int(headers["raw_partition"]) == original.partition()
    assert int(headers["raw_offset"]) == original.offset()


@pytest.mark.integration
def test_redelivery_gives_the_same_keys(live):
    servers, topics = live
    publisher = Publisher(create_producer(servers))
    value = json.dumps(payload()).encode()
    publisher.publish([OutgoingMessage(topics.raw, value, HEADERS)])
    # A second group starts from the beginning, like a crash before the commit.
    consume_and_process(servers, topics, "first", 1, publisher)
    consume_and_process(servers, topics, "second", 1, publisher)
    first, second = read(topics.canonical, 2)
    assert first.value() == second.value()
