"""Worker: canonical.events -> latest vehicle state.

Run: python -m meridian.analyzer

Separate from the writer, so a fault here never stops events being stored.
Only events newer than a vehicle's state change it, which makes redelivery and
late arrival harmless.
"""

import logging
import os

import psycopg
from confluent_kafka import Message
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv
from psycopg.rows import dict_row

from meridian.canonical import CanonicalEvent
from meridian.db import connect
from meridian.stream import (
    commit_batch,
    create_consumer,
    ensure_topic,
    raise_for_errors,
    stop_requested,
)
from meridian.writer import REJECTABLE

BATCH_SIZE = 500
STATE_COLUMNS = [
    "oem", "vehicle_id", "ts", "lat", "lon", "position_ts", "speed_kmh",
    "heading_deg", "fuel_pct", "battery_pct", "ignition_on",
]
UPSERT = (
    f"INSERT INTO vehicle_state ({', '.join(STATE_COLUMNS)}) "
    f"VALUES ({', '.join(f'%({c})s' for c in STATE_COLUMNS)}) "
    "ON CONFLICT (oem, vehicle_id) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in STATE_COLUMNS[2:])
    + ", version = nextval('vehicle_state_version'), updated_at = now()"
)

logger = logging.getLogger("analyzer")


def next_state(previous: dict | None, event: CanonicalEvent) -> dict:
    state = {c: getattr(event, c, None) for c in STATE_COLUMNS}
    state["position_ts"] = event.ts if event.lat is not None else None
    if event.lat is None and previous:  # keep the last known position
        for column in ("lat", "lon", "position_ts", "heading_deg"):
            state[column] = previous[column]
    return state


def load_states(conn, keys: list[tuple[str, str]]) -> dict:
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            "SELECT * FROM vehicle_state WHERE (oem, vehicle_id) IN "
            "(SELECT * FROM unnest(%s::text[], %s::text[])) FOR UPDATE",
            ([k[0] for k in keys], [k[1] for k in keys]),
        )
        return {(row["oem"], row["vehicle_id"]): row for row in cursor}


def apply(conn: psycopg.Connection, events: list[CanonicalEvent]) -> None:
    """Fold events into vehicle state, in one transaction."""
    events = sorted(events, key=lambda e: (e.oem, e.vehicle_id, e.ts))
    with conn.transaction():
        states = load_states(conn, sorted({(e.oem, e.vehicle_id) for e in events}))
        changed = {}
        for event in events:
            key = (event.oem, event.vehicle_id)
            previous = states.get(key)
            if previous and event.ts <= previous["ts"]:
                continue  # already seen, or older than what we have
            states[key] = changed[key] = next_state(previous, event)
        with conn.cursor() as cursor:
            cursor.executemany(UPSERT, list(changed.values()))


def analyze(conn: psycopg.Connection, events: list[CanonicalEvent]) -> None:
    """Apply a batch; if the database refuses it, skip only the events at fault."""
    try:
        apply(conn, events)
    except REJECTABLE:
        for event in events:
            try:
                apply(conn, [event])
            except REJECTABLE as error:  # the writer records these
                logger.warning("skipped %s: %s", event.event_id, error)


def parse(messages: list[Message]) -> list[CanonicalEvent]:
    events = []
    for message in messages:
        try:
            events.append(CanonicalEvent.model_validate_json(message.value()))
        except Exception as error:  # the writer records these
            logger.warning("unreadable message at %s: %s", message.offset(), error)
    return events


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    load_dotenv()
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ.get("CANONICAL_TOPIC", "canonical.events")
    ensure_topic(AdminClient({"bootstrap.servers": servers}), topic, keep_forever=True)

    stopping = stop_requested()
    with connect() as conn:
        consumer = create_consumer(servers, group="analyzer")
        consumer.subscribe([topic])
        logger.info("reading %s", topic)
        try:
            while not stopping():
                messages = consumer.consume(BATCH_SIZE, timeout=0.2)
                if messages:
                    raise_for_errors(messages)
                    analyze(conn, parse(messages))
                    commit_batch(consumer, messages)  # after the database
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
