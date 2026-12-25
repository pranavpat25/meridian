"""HTTP ingest: store raw OEM payloads in the stream, then acknowledge.

Payloads are not parsed here. Each non-blank line of the body becomes one
message holding exactly those bytes.
"""

import os
import re
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewTopic,
)
from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool

MAX_LINES = 1000
MAX_BYTES = 1_000_000
TIMEOUT_SECONDS = 10
PARTITIONS = 3
OEM_PATTERN = re.compile(r"[a-z0-9_-]{1,32}")
# -1 turns a limit off. Redpanda's default would delete data after 7 days.
KEEP_FOREVER = {"retention.ms": "-1", "retention.bytes": "-1"}


class PublishError(Exception):
    """The broker did not confirm every message of a batch."""


def ensure_topic(admin: AdminClient, topic: str) -> None:
    """Create the raw topic if needed and make sure it never expires data."""
    new = NewTopic(
        topic, num_partitions=PARTITIONS, replication_factor=1, config=KEEP_FOREVER
    )
    try:
        admin.create_topics([new])[topic].result(timeout=TIMEOUT_SECONDS)
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
        entries = [
            ConfigEntry(name, value, incremental_operation=AlterConfigOpType.SET)
            for name, value in KEEP_FOREVER.items()
        ]
        resource = ConfigResource(
            ConfigResource.Type.TOPIC, topic, incremental_configs=entries
        )
        futures = admin.incremental_alter_configs([resource])
        futures[resource].result(timeout=TIMEOUT_SECONDS)


class Publisher:
    def __init__(self, producer: Producer, topic: str):
        self.producer = producer
        self.topic = topic

    def publish(self, lines: list[bytes], headers: list[tuple[str, str]]) -> None:
        """Return only once the broker has confirmed every line."""
        lock = threading.Lock()
        finished = threading.Event()
        remaining = len(lines)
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
            for line in lines:
                self.producer.produce(
                    self.topic, value=line, headers=headers, on_delivery=on_delivery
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


@asynccontextmanager
async def lifespan(app: FastAPI):
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ.get("RAW_TOPIC", "raw.events")
    admin = AdminClient({"bootstrap.servers": servers})
    ensure_topic(admin, topic)
    producer = Producer(
        {
            "bootstrap.servers": servers,
            # Implies acks=all, and the client's own retries add no duplicates.
            "enable.idempotence": True,
            "message.timeout.ms": TIMEOUT_SECONDS * 1000,
        }
    )
    app.state.admin = admin
    app.state.publisher = Publisher(producer, topic)
    yield
    producer.flush(TIMEOUT_SECONDS)


app = FastAPI(title="Meridian ingest", lifespan=lifespan)


@app.get("/health")
def health(request: Request):
    try:
        request.app.state.admin.list_topics(timeout=2)
    except KafkaException:
        raise HTTPException(503, "stream unreachable")
    return {"status": "ok"}


async def read_body(request: Request) -> bytes:
    """Read the body, giving up as soon as it passes the size limit."""
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BYTES:
            raise HTTPException(413, f"body is larger than {MAX_BYTES} bytes")
    return bytes(body)


@app.post("/v1/ingest/{oem}", status_code=202)
async def ingest(oem: str, request: Request):
    # Unknown OEM names are accepted: they are quarantined later, not refused.
    if not OEM_PATTERN.fullmatch(oem):
        raise HTTPException(400, "invalid OEM name")
    body = await read_body(request)
    lines = [line.removesuffix(b"\r") for line in body.split(b"\n") if line.strip()]
    if not lines:
        raise HTTPException(400, "empty body")
    if len(lines) > MAX_LINES:
        raise HTTPException(413, f"more than {MAX_LINES} lines")

    received_at = datetime.now(timezone.utc).isoformat()
    headers = [("oem", oem), ("received_at", received_at)]
    try:
        # publish() blocks, so keep it off the event loop.
        await run_in_threadpool(request.app.state.publisher.publish, lines, headers)
    except PublishError as error:
        raise HTTPException(503, f"not stored, retry the batch: {error}")
    return {"accepted": len(lines)}
