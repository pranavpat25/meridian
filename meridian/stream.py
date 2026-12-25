"""Shared Redpanda code: topic setup and confirmed publishing."""

import threading
import time
from dataclasses import dataclass

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewTopic,
)

TIMEOUT_SECONDS = 10
PARTITIONS = 3
# -1 turns a limit off. Redpanda's default would delete data after 7 days.
KEEP_FOREVER = {"retention.ms": "-1", "retention.bytes": "-1"}
# Ingest accepts 1,000,000 bytes. This leaves room for the headers quarantine
# adds, and stays below the broker's own limit of 1,048,576.
MAX_MESSAGE_BYTES = 1_040_000


class PublishError(Exception):
    """The broker did not confirm every message of a batch."""


@dataclass(frozen=True)
class OutgoingMessage:
    topic: str
    value: bytes | None
    headers: list[tuple[str, str | bytes | None]]
    key: str | None = None


def ensure_topic(admin: AdminClient, topic: str, keep_forever: bool) -> None:
    """Create the topic if needed. With keep_forever, its data never expires."""
    config = KEEP_FOREVER if keep_forever else {}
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
            for name, value in KEEP_FOREVER.items()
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
