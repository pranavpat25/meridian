"""Shared Redpanda code: topics, confirmed publishing and consuming."""

import signal
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Message,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewTopic,
)
from pydantic import ValidationError

TIMEOUT_SECONDS = 10
PARTITIONS = 3
# consume() waits this long for a full batch before returning a partial one, so
# it is added to the latency of every event. It was 1 s; see docs/benchmarks.md.
BATCH_WAIT_SECONDS = 0.05
# -1 turns a limit off. Redpanda's default would delete data after 7 days.
# write.caching off: acknowledge only after the data is on disk. The dev mode
# turns it on, and a killed broker could then lose acknowledged events.
DURABLE = {"retention.ms": "-1", "retention.bytes": "-1", "write.caching": "false"}
# Ingest accepts 1,000,000 bytes. This leaves room for the headers quarantine
# adds, and stays below the broker's own limit of 1,048,576.
MAX_MESSAGE_BYTES = 1_040_000
# A reason can quote a payload; keep it from making a message too large.
MAX_REASON_CHARS = 500


class PublishError(Exception):
    """The broker did not confirm every message of a batch."""


@dataclass(frozen=True)
class OutgoingMessage:
    topic: str
    value: bytes | None
    headers: list[tuple[str, str | bytes | None]]
    key: str | None = None


def ensure_topic(admin: AdminClient, topic: str, keep_forever: bool) -> None:
    """Create the topic if needed. With keep_forever, its data is durable."""
    config = DURABLE if keep_forever else {}
    new = NewTopic(
        topic, num_partitions=PARTITIONS, replication_factor=1, config=config
    )
    try:
        admin.create_topics([new])[topic].result(timeout=TIMEOUT_SECONDS)
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
        if not keep_forever:
            return
        entries = [
            ConfigEntry(name, value, incremental_operation=AlterConfigOpType.SET)
            for name, value in DURABLE.items()
        ]
        resource = ConfigResource(
            ConfigResource.Type.TOPIC, topic, incremental_configs=entries
        )
        futures = admin.incremental_alter_configs([resource])
        futures[resource].result(timeout=TIMEOUT_SECONDS)


def create_producer(servers: str) -> Producer:
    return Producer(
        {
            "bootstrap.servers": servers,
            # Implies acks=all, and the client's own retries add no duplicates.
            "enable.idempotence": True,
            "message.timeout.ms": TIMEOUT_SECONDS * 1000,
            "message.max.bytes": MAX_MESSAGE_BYTES,
        }
    )


class Publisher:
    def __init__(self, producer: Producer):
        self.producer = producer

    def publish(self, messages: list[OutgoingMessage]) -> None:
        """Return only once the broker has confirmed every message."""
        lock = threading.Lock()
        finished = threading.Event()
        remaining = len(messages)
        errors = []

        # The producer is shared, so each batch counts only its own replies.
        def on_delivery(error, message):
            nonlocal remaining
            with lock:
                if error:
                    errors.append(error)
                remaining -= 1
                if remaining == 0:
                    finished.set()

        try:
            for message in messages:
                self.producer.produce(
                    message.topic,
                    value=message.value,
                    key=message.key,
                    headers=message.headers,
                    on_delivery=on_delivery,
                )
        except (BufferError, KafkaException) as error:
            raise PublishError(str(error)) from error

        deadline = time.monotonic() + TIMEOUT_SECONDS
        while not finished.is_set() and time.monotonic() < deadline:
            self.producer.poll(0.05)  # runs the delivery callbacks

        if errors:
            raise PublishError(str(errors[0]))
        if not finished.is_set():
            raise PublishError("timed out waiting for confirmation")


def create_consumer(servers: str, group: str) -> Consumer:
    """A consumer that commits only when told to."""
    return Consumer(
        {
            "bootstrap.servers": servers,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            # How long a killed worker keeps its partitions before its
            # replacement gets them. The default is 45 s.
            "session.timeout.ms": 10_000,
        }
    )


def raise_for_errors(messages: list[Message]) -> None:
    for message in messages:
        if message.error():
            raise KafkaException(message.error())


def commit_batch(consumer: Consumer, messages: list[Message]) -> None:
    """Mark a batch of one topic as done."""
    # The committed offset is the next one to read, hence + 1.
    next_offsets = {(m.topic(), m.partition()): m.offset() + 1 for m in messages}
    consumer.commit(
        offsets=[TopicPartition(t, p, o) for (t, p), o in next_offsets.items()],
        asynchronous=False,
    )


def location_headers(message: Message, prefix: str) -> list[tuple[str, str]]:
    """Where a message came from, so a set-aside copy can be traced back."""
    return [
        (f"{prefix}_topic", message.topic()),
        (f"{prefix}_partition", str(message.partition())),
        (f"{prefix}_offset", str(message.offset())),
    ]


def describe(error: Exception) -> str:
    """A short, readable reason for setting a message aside."""
    if isinstance(error, ValidationError):
        text = "; ".join(
            f"{'.'.join(map(str, e['loc'])) or 'event'}: {e['msg']}"
            for e in error.errors()
        )
    else:
        text = str(error)
    return f"{type(error).__name__}: {text}"[:MAX_REASON_CHARS]


def stop_requested() -> Callable[[], bool]:
    """Catch stop signals, so a worker can finish its batch and leave cleanly."""
    stopping = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())  # docker compose stop
    signal.signal(signal.SIGINT, lambda *_: stopping.set())
    return stopping.is_set
