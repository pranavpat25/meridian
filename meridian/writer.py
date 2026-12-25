"""Worker: canonical.events -> PostgreSQL.

Run: python -m meridian.writer

Offsets are committed only after the database transaction commits, so a crash
or a PostgreSQL outage repeats events but never loses them. Repeats are ignored
by the primary key. An event the database can never accept goes to
canonical.rejected. Any other failure stops the worker, and Docker restarts it.
"""

import logging
import os

import psycopg
from confluent_kafka import Consumer, Message
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv
from psycopg import sql

from meridian.canonical import CanonicalEvent
from meridian.db import connect
from meridian.stream import (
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
STATEMENT_TIMEOUT = "30s"

# Errors caused by the row itself: retrying can never succeed. Everything else
# (server down, missing table, disk full) must stop the worker instead.
REJECTABLE = (
    psycopg.DataError,
    psycopg.IntegrityError,
    psycopg.errors.ProgramLimitExceeded,  # e.g. a key too long to index
)

COLUMNS = list(CanonicalEvent.model_fields)
INSERT = sql.SQL(
    "INSERT INTO canonical_events ({}) VALUES ({}) ON CONFLICT DO NOTHING"
).format(
    sql.SQL(", ").join(map(sql.Identifier, COLUMNS)),
    sql.SQL(", ").join(map(sql.Placeholder, COLUMNS)),
)

logger = logging.getLogger("writer")


def insert_events(
    conn: psycopg.Connection, events: list[CanonicalEvent]
) -> tuple[int, list[tuple[int, Exception]]]:
    """Insert a batch. Return the new row count and the (index, error) refused.

    The connection must be in autocommit mode, so each transaction() commits.
    """
    rows = [event.model_dump() for event in events]
    try:
        with conn.transaction(), conn.cursor() as cursor:
            cursor.executemany(INSERT, rows)
            inserted = cursor.rowcount
        return inserted, []
    except REJECTABLE:
        logger.warning("batch refused, inserting its events one at a time")

    inserted, refused = 0, []
    for index, row in enumerate(rows):
        try:
            with conn.transaction():
                inserted += conn.execute(INSERT, row).rowcount
        except REJECTABLE as error:
            refused.append((index, error))
    return inserted, refused


def rejection(message: Message, error: Exception, topic: str) -> OutgoingMessage:
    reason = describe(error)
    logger.warning(
        "rejected %s[%s]@%s: %s",
        message.topic(),
        message.partition(),
        message.offset(),
        reason,
    )
    return OutgoingMessage(
        topic,
        message.value(),
        headers=[
            ("reason", reason.encode(errors="replace")),
            *location_headers(message, "source"),
        ],
    )


def process_batch(
    consumer: Consumer,
    publisher: Publisher,
    conn: psycopg.Connection,
    messages: list[Message],
    rejected_topic: str,
) -> int:
    """Store a batch, then commit its offsets. Return the number of new rows."""
    raise_for_errors(messages)

    parsed, rejected = [], []
    for message in messages:
        try:
            event = CanonicalEvent.model_validate_json(message.value())
            parsed.append((message, event))
        except Exception as error:  # deliberate: one bad message must not stop us
            rejected.append(rejection(message, error, rejected_topic))

    inserted, refused = insert_events(conn, [event for _, event in parsed])
    rejected += [rejection(parsed[i][0], e, rejected_topic) for i, e in refused]

    # Order matters: rows committed, rejects confirmed, and only then offsets.
    if rejected:
        publisher.publish(rejected)
    commit_batch(consumer, messages)
    return inserted


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    load_dotenv()
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ.get("CANONICAL_TOPIC", "canonical.events")
    rejected_topic = os.environ.get("REJECTED_TOPIC", "canonical.rejected")
    admin = AdminClient({"bootstrap.servers": servers})
    ensure_topic(admin, topic, keep_forever=True)
    ensure_topic(admin, rejected_topic, keep_forever=True)

    stopping = stop_requested()
    publisher = Publisher(create_producer(servers))
    with connect() as conn:
        conn.execute(
            sql.SQL("SET statement_timeout = {}").format(STATEMENT_TIMEOUT)
        )
        consumer = create_consumer(servers, group="writer")
        consumer.subscribe([topic])
        logger.info("reading %s", topic)
        try:
            while not stopping():
                messages = consumer.consume(BATCH_SIZE, timeout=1)
                if messages:
                    new = process_batch(
                        consumer, publisher, conn, messages, rejected_topic
                    )
                    logger.info("read %d events, %d new", len(messages), new)
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
