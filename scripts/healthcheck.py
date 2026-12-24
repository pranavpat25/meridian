"""Prove that PostgreSQL and Redpanda are usable, not just listening.

Run from the repo root: .venv/bin/python scripts/healthcheck.py
Exit code is 0 if both services pass and 1 otherwise.
"""

import os
import sys
import time
import uuid

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from dotenv import load_dotenv

TIMEOUT_SECONDS = 10


def check_postgres() -> str:
    """Run one query per extension. Returns a summary, raises on failure."""
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        connect_timeout=TIMEOUT_SECONDS,
        options=f"-c statement_timeout={TIMEOUT_SECONDS * 1000}",
    ) as conn:
        versions = dict(
            conn.execute(
                "SELECT extname, extversion FROM pg_extension "
                "WHERE extname IN ('timescaledb', 'postgis')"
            ).fetchall()
        )
        for name in ("timescaledb", "postgis"):
            if name not in versions:
                raise RuntimeError(f"extension {name} is not installed")

        # PostGIS: one degree of longitude at the equator is about 111 km.
        metres = conn.execute(
            "SELECT ST_Distance('POINT(0 0)'::geography, 'POINT(1 0)'::geography)"
        ).fetchone()[0]
        if not 111_000 < metres < 112_000:
            raise RuntimeError(f"unexpected PostGIS distance: {metres}")

        # TimescaleDB: 10:07 falls in the 5-minute bucket that starts at 10:05.
        bucket = conn.execute(
            "SELECT time_bucket('5 minutes', TIMESTAMP '2026-01-01 10:07')"
        ).fetchone()[0]
        if (bucket.hour, bucket.minute) != (10, 5):
            raise RuntimeError(f"unexpected TimescaleDB bucket: {bucket}")

    return f"timescaledb {versions['timescaledb']}, postgis {versions['postgis']}"


def check_redpanda() -> str:
    """Send one message through a temporary topic. Raises on failure."""
    config = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        # Silence the client's own connection logs; we report errors ourselves.
        "log_level": 0,
    }
    topic = f"healthcheck-{uuid.uuid4()}"
    payload = uuid.uuid4().bytes

    admin = AdminClient(config)
    admin.list_topics(timeout=TIMEOUT_SECONDS)  # fails fast if unreachable
    admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)],
        operation_timeout=TIMEOUT_SECONDS,
    )[topic].result(timeout=TIMEOUT_SECONDS)
    try:
        _produce(config, topic, payload)
        _consume(config, topic, payload)
    finally:
        admin.delete_topics([topic])[topic].result(timeout=TIMEOUT_SECONDS)

    return "produced and consumed one message"


def _produce(config: dict, topic: str, payload: bytes) -> None:
    errors = []
    producer = Producer({**config, "message.timeout.ms": TIMEOUT_SECONDS * 1000})
    producer.produce(
        topic, payload, on_delivery=lambda err, msg: errors.append(err) if err else None
    )
    # produce() only queues the message; flush() waits for the broker's reply.
    if producer.flush(TIMEOUT_SECONDS) > 0:
        raise RuntimeError("message was not delivered in time")
    if errors:
        raise RuntimeError(f"message was not delivered: {errors[0]}")


def _consume(config: dict, topic: str, payload: bytes) -> None:
    # group.id is mandatory, but assign() reads the partition directly,
    # so no consumer group is joined and no offset is committed.
    consumer = Consumer(
        {**config, "group.id": "healthcheck", "enable.auto.commit": False}
    )
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None or message.error():
                continue
            if message.value() != payload:
                raise RuntimeError("read back a different message")
            return
        raise RuntimeError("message was not read back in time")
    finally:
        consumer.close()


def main() -> int:
    load_dotenv()
    healthy = True
    for name, check in (("PostgreSQL", check_postgres), ("Redpanda", check_redpanda)):
        try:
            print(f"OK    {name}: {check()}")
        except Exception as error:  # any failure at all means "not healthy"
            healthy = False
            print(f"FAIL  {name}: {type(error).__name__}: {error}")
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())
