import os
import subprocess
import time
import uuid

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource
from dotenv import load_dotenv
from fastapi.testclient import TestClient

from meridian import ingest, stream

MESSAGE = stream.OutgoingMessage("t", b"a", headers=[])


class FakePublisher:
    def __init__(self, error=None):
        self.error = error
        self.batches = []

    def publish(self, messages):
        if self.error:
            raise self.error
        self.batches.append(messages)


class FakeProducer:
    """Confirms (or fails) queued messages only when poll() is called."""

    def __init__(self, confirm=True, error=None):
        self.confirm, self.error = confirm, error
        self.pending = []

    def produce(self, topic, value, key, headers, on_delivery):
        self.pending.append(on_delivery)

    def poll(self, timeout):
        while self.confirm and self.pending:
            self.pending.pop()(self.error, None)


@pytest.fixture(autouse=True)
def raw_topic():
    ingest.app.state.raw_topic = "raw"


@pytest.fixture
def publisher():
    ingest.app.state.publisher = FakePublisher()
    return ingest.app.state.publisher


def post(body, oem="voltra"):
    # No "with": the lifespan (which connects to Redpanda) does not run.
    return TestClient(ingest.app).post(f"/v1/ingest/{oem}", content=body)


def test_lines_are_published_byte_for_byte(publisher):
    response = post(b'{"a": 1}\r\n\n  VLT,caf\xc3\xa9, x \nnot json\n')
    assert (response.status_code, response.json()) == (202, {"accepted": 3})
    messages = publisher.batches[0]
    headers = dict(messages[0].headers)
    assert {m.topic for m in messages} == {"raw"}
    assert [m.value for m in messages] == [b'{"a": 1}', b"  VLT,caf\xc3\xa9, x ", b"not json"]
    assert headers["oem"] == "voltra"
    assert headers["received_at"].endswith("+00:00")


def test_unknown_oem_is_accepted(publisher):
    assert post(b"x", oem="mystery-1").status_code == 202


@pytest.mark.parametrize(
    "body, oem, status",
    [
        (b"", "voltra", 400),
        (b"\n \r\n", "voltra", 400),
        (b"x", "Bad.Name", 400),
        (b"x\n" * (ingest.MAX_LINES + 1), "voltra", 413),
        (b"x" * (ingest.MAX_BYTES + 1), "voltra", 413),
    ],
    ids=["empty", "blank", "bad-oem", "too-many-lines", "too-big"],
)
def test_rejected_requests_publish_nothing(publisher, body, oem, status):
    assert post(body, oem).status_code == status
    assert publisher.batches == []


@pytest.mark.parametrize(
    "headers, status",
    [
        ({"origin": "https://evil.example"}, 403),
        ({"origin": "null"}, 403),
        ({"host": "evil.example"}, 400),
        ({"origin": "http://localhost:8000"}, 202),
        ({"host": "ingest:8000"}, 202),  # the simulator, inside Compose
    ],
)
def test_other_websites_cannot_send_events(publisher, headers, status):
    client = TestClient(ingest.app)
    response = client.post("/v1/ingest/voltra", content=b"x", headers=headers)
    assert response.status_code == status
    assert len(publisher.batches) == (1 if status == 202 else 0)


def test_failed_publish_returns_503():
    ingest.app.state.publisher = FakePublisher(stream.PublishError("down"))
    assert post(b"x").status_code == 503


def test_publish_returns_once_all_are_confirmed():
    producer = FakeProducer()
    stream.Publisher(producer).publish([MESSAGE, MESSAGE])
    assert producer.pending == []


@pytest.mark.parametrize(
    "producer",
    [FakeProducer(confirm=False), FakeProducer(error="broker said no")],
    ids=["no-reply", "error-reply"],
)
def test_publish_fails_without_confirmation(monkeypatch, producer):
    monkeypatch.setattr(stream, "TIMEOUT_SECONDS", 0.2)
    with pytest.raises(stream.PublishError):
        stream.Publisher(producer).publish([MESSAGE])


@pytest.fixture
def temp_topic(monkeypatch):
    load_dotenv()
    topic = f"test-raw-{uuid.uuid4().hex}"
    monkeypatch.setenv("RAW_TOPIC", topic)
    yield topic
    admin = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    admin.delete_topics([topic])[topic].result(timeout=10)


@pytest.mark.integration
def test_posted_lines_can_be_read_back(temp_topic):
    with TestClient(ingest.app) as client:
        assert client.get("/health").status_code == 200
        response = client.post("/v1/ingest/voltra", content=b"one\ntwo\n")
        assert response.status_code == 202

        admin = client.app.state.admin
        resource = ConfigResource(ConfigResource.Type.TOPIC, temp_topic)
        config = admin.describe_configs([resource])[resource].result(timeout=10)
        assert config["retention.ms"].value == "-1"
        assert config["retention.bytes"].value == "-1"
        assert config["write.caching"].value == "false"

    assert sorted(m.value() for m in read(temp_topic, 2)) == [b"one", b"two"]
    assert dict(read(temp_topic, 2)[0].headers())["oem"] == b"voltra"


@pytest.mark.integration
def test_existing_topic_is_changed_to_keep_data(temp_topic):
    admin = AdminClient({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"]})
    admin.create_topics(
        [stream.NewTopic(temp_topic, 1, 1, config={"retention.ms": "1000"})]
    )[temp_topic].result(timeout=10)

    stream.ensure_topic(admin, temp_topic, keep_forever=True)

    resource = ConfigResource(ConfigResource.Type.TOPIC, temp_topic)
    config = admin.describe_configs([resource])[resource].result(timeout=10)
    assert config["retention.ms"].value == "-1"
    assert config["write.caching"].value == "false"


@pytest.mark.integration
def test_broker_does_not_skip_fsync():
    # write.caching=false means nothing if the broker ignores fsync itself.
    command = subprocess.run(
        ["docker", "compose", "exec", "-T", "redpanda", "cat", "/proc/1/cmdline"],
        check=True, capture_output=True, text=True,
    ).stdout.split("\0")
    flags = [a for a in command if a.startswith("--unsafe-bypass-fsync")]
    assert flags == ["--unsafe-bypass-fsync=false"]


def read(topic, count):
    consumer = Consumer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "group.id": "test",
            "enable.auto.commit": False,
        }
    )
    consumer.assign(
        [TopicPartition(topic, p, 0) for p in range(stream.PARTITIONS)]
    )
    messages, deadline = [], time.monotonic() + 10
    while len(messages) < count and time.monotonic() < deadline:
        message = consumer.poll(0.5)
        if message is not None and not message.error():
            messages.append(message)
    consumer.close()
    return messages
