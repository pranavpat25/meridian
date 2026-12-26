"""Worker: keep quarantined payloads in PostgreSQL and replay them.

Run: python -m meridian.quarantine

Replay converts a pending payload with the current mappings and, if that works,
publishes the event to canonical.events. It does not go back through raw.events,
so it cannot race the normalizer's mapping refresh.
"""

import logging
import os
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Message
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv

from meridian.db import connect
from meridian.mappings import load_adapters
from meridian.stream import (
    OutgoingMessage,
    Publisher,
    commit_batch,
    create_consumer,
    create_producer,
    describe,
    ensure_topic,
    raise_for_errors,
    stop_requested,
)

BATCH_SIZE = 500
REPLAY_SECONDS = 3

logger = logging.getLogger("quarantine")


def text(value: bytes | None, fallback: str) -> str:
    """Header bytes as text PostgreSQL accepts."""
    if value is None:
        return fallback
    return value.decode(errors="replace").replace("\x00", "")


def as_row(message: Message) -> tuple:
    headers = dict(message.headers() or [])
    try:
        received_at = datetime.fromisoformat(headers["received_at"].decode())
    except (KeyError, ValueError):
        received_at = datetime.now(timezone.utc)
    # The raw location identifies the payload; fall back to this message's own.
    return (
        text(headers.get("oem"), "unknown"),
        message.value() or b"",
        text(headers.get("reason"), "no reason recorded"),
        received_at,
        text(headers.get("raw_topic"), message.topic()),
        int(headers.get("raw_partition") or message.partition()),
        int(headers.get("raw_offset") or message.offset()),
    )


def store(conn: psycopg.Connection, messages: list[Message]) -> int:
    with conn.transaction(), conn.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO quarantine (oem, payload, reason, received_at, "
            "source_topic, source_partition, source_offset) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            [as_row(message) for message in messages],
        )
        return cursor.rowcount


def replay(conn: psycopg.Connection, publisher: Publisher, topic: str) -> int:
    """Retry rows whose OEM has a mapping newer than the last one tried."""
    adapters = load_adapters(conn)
    latest = dict(
        conn.execute("SELECT oem, max(id) FROM mappings GROUP BY oem").fetchall()
    )
    replayed = 0
    for oem, mapping_id in latest.items():
        rows = conn.execute(
            "SELECT id, payload, received_at FROM quarantine "
            "WHERE status = 'pending' AND oem = %s AND tried_mapping_id < %s "
            "ORDER BY id LIMIT %s",
            (oem, mapping_id, BATCH_SIZE),
        ).fetchall()
        events, done, failed = [], [], []
        for row_id, payload, received_at in rows:
            try:
                event = adapters[oem](bytes(payload), received_at)
                events.append(
                    OutgoingMessage(
                        topic,
                        event.model_dump_json().encode(),
                        headers=[],
                        key=event.vehicle_id,
                    )
                )
                done.append(row_id)
            except Exception as error:  # still unreadable: stays in quarantine
                failed.append((describe(error), mapping_id, row_id))
        if events:
            publisher.publish(events)  # before marking, so nothing is skipped
        with conn.transaction(), conn.cursor() as cursor:
            cursor.execute(
                "UPDATE quarantine SET status = 'replayed', replayed_at = now() "
                "WHERE id = ANY(%s)",
                (done,),
            )
            cursor.executemany(
                "UPDATE quarantine SET reason = %s, tried_mapping_id = %s "
                "WHERE id = %s",
                [(reason.replace("\x00", ""), m, i) for reason, m, i in failed],
            )
        replayed += len(done)
    return replayed


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    load_dotenv()
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ.get("QUARANTINE_TOPIC", "quarantine.events")
    canonical = os.environ.get("CANONICAL_TOPIC", "canonical.events")
    admin = AdminClient({"bootstrap.servers": servers})
    ensure_topic(admin, topic, keep_forever=True)
    ensure_topic(admin, canonical, keep_forever=True)

    stopping = stop_requested()
    publisher = Publisher(create_producer(servers))
    with connect() as conn:
        consumer = create_consumer(servers, group="quarantine")
        consumer.subscribe([topic])
        logger.info("reading %s", topic)
        next_replay = 0.0
        try:
            while not stopping():
                messages = consumer.consume(BATCH_SIZE, timeout=1)
                if messages:
                    raise_for_errors(messages)
                    new = store(conn, messages)
                    commit_batch(consumer, messages)  # after the database
                    logger.info("stored %d quarantined payloads", new)
                if time.monotonic() >= next_replay:
                    next_replay = time.monotonic() + REPLAY_SECONDS
                    if count := replay(conn, publisher, canonical):
                        logger.info("replayed %d payloads", count)
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
