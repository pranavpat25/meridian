"""Worker: raw.events -> canonical.events, or quarantine.events on failure.

Run: python -m meridian.normalizer

Offsets are committed only after the results are confirmed, so a crash can
repeat messages but never lose them. Any problem with a payload sends it to
quarantine; any problem with the stream stops the worker, and Docker restarts it.
"""

import logging
import os
import time
from dataclasses import dataclass
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, Message
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv

from meridian.db import connect
from meridian.mappings import Adapter, load_adapters
from meridian.stream import (
    BATCH_WAIT_SECONDS,
    MAX_REASON_CHARS,
    OutgoingMessage,
    Publisher,
    commit_batch,
    create_consumer,
    create_producer,
    describe,
    ensure_topic,
    location_headers,
    raise_for_errors,
    stop_requested,
)

BATCH_SIZE = 500
MAPPING_REFRESH_SECONDS = 5
# OEM name -> converter, loaded from the mappings table.
ADAPTERS: dict[str, Adapter] = {}

logger = logging.getLogger("normalizer")


@dataclass(frozen=True)
class Topics:
    raw: str
    canonical: str
    quarantine: str


def convert(message: Message, topics: Topics) -> OutgoingMessage:
    """Return the message to publish. Never raises because of a bad payload."""
    try:
        headers = dict(message.headers() or [])
        oem = headers["oem"].decode()
        received_at = datetime.fromisoformat(headers["received_at"].decode())
        if oem not in ADAPTERS:
            raise LookupError(f"no mapping for OEM {oem!r}")
        event = ADAPTERS[oem](message.value(), received_at)
        return OutgoingMessage(
            topics.canonical,
            event.model_dump_json().encode(),
            headers=[],
            key=event.vehicle_id,
        )
    except Exception as error:  # deliberate: one bad message must not stop us
        reason = describe(error)
        logger.warning(
            "quarantined %s[%s]@%s: %s",
            message.topic(),
            message.partition(),
            message.offset(),
            reason,
        )
        return OutgoingMessage(
            topics.quarantine,
            message.value(),
            headers=[
                *(message.headers() or []),
                ("reason", reason.encode(errors="replace")),
                *location_headers(message, "raw"),
            ],
        )


def process_batch(
    consumer: Consumer, publisher: Publisher, messages: list[Message], topics: Topics
) -> None:
    raise_for_errors(messages)

    # If this raises, nothing is committed and the batch is read again.
    publisher.publish([convert(message, topics) for message in messages])

    commit_batch(consumer, messages)


def refresh_adapters() -> None:
    with connect() as conn:
        loaded = load_adapters(conn)
    ADAPTERS.clear()
    ADAPTERS.update(loaded)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    load_dotenv()
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topics = Topics(
        raw=os.environ.get("RAW_TOPIC", "raw.events"),
        canonical=os.environ.get("CANONICAL_TOPIC", "canonical.events"),
        quarantine=os.environ.get("QUARANTINE_TOPIC", "quarantine.events"),
    )
    admin = AdminClient({"bootstrap.servers": servers})
    ensure_topic(admin, topics.raw, keep_forever=True)
    ensure_topic(admin, topics.quarantine, keep_forever=True)
    # Kept forever too: if the writer is down, nothing here may expire.
    ensure_topic(admin, topics.canonical, keep_forever=True)

    stopping = stop_requested()
    # Without mappings every payload would be quarantined, so fail if this does.
    refresh_adapters()
    refreshed = time.monotonic()

    publisher = Publisher(create_producer(servers))
    consumer = create_consumer(servers, group="normalizer")
    consumer.subscribe([topics.raw])
    logger.info("reading %s", topics.raw)
    try:
        while not stopping():
            if time.monotonic() - refreshed >= MAPPING_REFRESH_SECONDS:
                refreshed = time.monotonic()
                try:
                    refresh_adapters()
                except psycopg.Error as error:
                    # Keep working with the mappings already loaded.
                    logger.warning("could not reload mappings: %s", error)
            messages = consumer.consume(BATCH_SIZE, timeout=BATCH_WAIT_SECONDS)
            if messages:
                process_batch(consumer, publisher, messages, topics)
                logger.info("processed %d messages", len(messages))
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
