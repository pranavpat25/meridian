"""HTTP ingest: store raw OEM payloads in the stream, then acknowledge.

Payloads are not parsed here. Each non-blank line of the body becomes one
message holding exactly those bytes.

There are no accounts: it listens on localhost only. Browsers name the calling
website in the Origin header, so requests from other websites are refused.
"""

import os
import re
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from urllib.parse import urlsplit

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient
from fastapi import FastAPI, HTTPException, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.trustedhost import TrustedHostMiddleware

from meridian.stream import (
    TIMEOUT_SECONDS,
    OutgoingMessage,
    Publisher,
    PublishError,
    create_producer,
    ensure_topic,
)

MAX_LINES = 1000
MAX_BYTES = 1_000_000
ALLOWED_HOSTS = ["localhost", "127.0.0.1", "ingest", "testserver"]
OEM_PATTERN = re.compile(r"[a-z0-9_-]{1,32}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ.get("RAW_TOPIC", "raw.events")
    admin = AdminClient({"bootstrap.servers": servers})
    ensure_topic(admin, topic, keep_forever=True)
    producer = create_producer(servers)
    app.state.admin = admin
    app.state.raw_topic = topic
    app.state.publisher = Publisher(producer)
    yield
    producer.flush(TIMEOUT_SECONDS)


app = FastAPI(title="Meridian ingest", lifespan=lifespan)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=ALLOWED_HOSTS)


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
    origin = request.headers.get("origin")  # devices and servers send none
    if origin is not None and urlsplit(origin).hostname not in ALLOWED_HOSTS:
        raise HTTPException(403, "requests from other websites are refused")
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
    topic = request.app.state.raw_topic
    messages = [OutgoingMessage(topic, line, headers) for line in lines]
    try:
        # publish() blocks, so keep it off the event loop.
        await run_in_threadpool(request.app.state.publisher.publish, messages)
    except PublishError as error:
        raise HTTPException(503, f"not stored, retry the batch: {error}")
    return {"accepted": len(lines)}
