"""Worker: canonical.events -> latest vehicle state and alerts.

Run: python -m meridian.analyzer

Separate from the writer, so a fault here never stops events being stored.
Only events newer than a vehicle's state change it, which makes redelivery and
late arrival harmless. An older event still shows that the vehicle is not silent.
"""

import logging
import os
import time

import psycopg
from confluent_kafka import Message
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv
from psycopg.rows import dict_row

from meridian import rules
from meridian.canonical import CanonicalEvent
from meridian.db import connect
from meridian.stream import (
    BATCH_WAIT_SECONDS,
    commit_batch,
    create_consumer,
    ensure_topic,
    raise_for_errors,
    stop_requested,
)
from meridian.writer import REJECTABLE

BATCH_SIZE = 500
STALE_CHECK_SECONDS = 5
BACKLOG_SECONDS = 5  # a message that waited longer means we are catching up
STATE_COLUMNS = [
    "oem", "vehicle_id", "ts", "lat", "lon", "position_ts", "speed_kmh",
    "heading_deg", "fuel_pct", "battery_pct", "ignition_on", "inside", "stale",
]
UPSERT = (
    f"INSERT INTO vehicle_state ({', '.join(STATE_COLUMNS)}) "
    f"VALUES ({', '.join(f'%({c})s' for c in STATE_COLUMNS)}) "
    "ON CONFLICT (oem, vehicle_id) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in STATE_COLUMNS[2:])
    + ", version = nextval('vehicle_state_version'), updated_at = now()"
)
# For an event too old to change the state. A redelivered or replayed event was
# received before updated_at, so it changes nothing.
HEARD = (
    "UPDATE vehicle_state SET updated_at = %(at)s, stale = false, "
    "version = CASE WHEN stale THEN nextval('vehicle_state_version') ELSE version END "
    "WHERE oem = %(oem)s AND vehicle_id = %(vehicle_id)s AND updated_at < %(at)s"
)

logger = logging.getLogger("analyzer")


def next_state(previous: dict | None, event: CanonicalEvent) -> dict:
    state = {c: getattr(event, c, None) for c in STATE_COLUMNS}
    state["inside"] = previous["inside"] if previous else []
    state["stale"] = False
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


def containing(conn, positions: list[tuple]) -> list[list[int]]:
    """For each (lat, lon), the ids of the geofences around it."""
    found = [[] for _ in positions]
    rows = conn.execute(
        "SELECT p.i, g.id FROM unnest(%s::int[], %s::float8[], %s::float8[]) "
        "AS p(i, lat, lon) JOIN geofences g ON ST_Covers(g.area, "
        "ST_SetSRID(ST_MakePoint(p.lon, p.lat), 4326)::geography) ORDER BY g.id",
        (
            [i for i, (lat, _) in enumerate(positions) if lat is not None],
            [lat for lat, _ in positions if lat is not None],
            [lon for lat, lon in positions if lat is not None],
        ),
    ).fetchall()
    for i, geofence_id in rows:
        found[i].append(geofence_id)
    return found


def crossings(
    before: list[int], after: list[int], names: dict[int, str]
) -> list[tuple[str, str, str]]:
    """(kind, detail, ref) for each boundary crossed. Deleted zones are ignored."""
    changes = [("geofence_enter", "entered", i) for i in after if i not in before]
    changes += [("geofence_exit", "left", i) for i in before if i not in after]
    return [
        (kind, f"{verb} {names[i]}", str(i))
        for kind, verb, i in changes
        if i in names
    ]


def apply(conn: psycopg.Connection, events: list[CanonicalEvent]) -> None:
    """Fold events into vehicle state and alerts, in one transaction."""
    events = sorted(events, key=lambda e: (e.oem, e.vehicle_id, e.ts))
    with conn.transaction():
        states = load_states(conn, sorted({(e.oem, e.vehicle_id) for e in events}))
        names = dict(conn.execute("SELECT id, name FROM geofences").fetchall())
        changed, alerts, heard = {}, [], []
        zones_around = containing(
            conn,
            [(s["lat"], s["lon"]) for s in states.values()]
            + [(e.lat, e.lon) for e in events],
        )
        # A zone drawn around a vehicle since its last event is not a crossing.
        for state, zones in zip(states.values(), zones_around):
            state["inside"] = sorted({*state["inside"], *zones})
        for event, zones in zip(events, zones_around[len(states):]):
            key = (event.oem, event.vehicle_id)
            previous = states.get(key)
            if previous and event.ts <= previous["ts"]:
                # Already seen, or older than what we have.
                heard.append({"oem": key[0], "vehicle_id": key[1], "at": event.received_at})
                continue
            state = next_state(previous, event)
            if event.lat is not None:
                state["inside"] = zones
            found = [(*rule, "") for rule in rules.check(previous, event)] if previous else []
            # A vehicle's first position is where it is, not a crossing.
            if previous and previous["lat"] is not None and event.lat is not None:
                found += crossings(previous["inside"], zones, names)
            alerts += [
                (*key, kind, event.ts, state["lat"], state["lon"], detail, ref)
                for kind, detail, ref in found
            ]
            states[key] = changed[key] = state
        with conn.cursor() as cursor:
            cursor.executemany(UPSERT, list(changed.values()))
            cursor.executemany(HEARD, heard)
            insert_alerts(cursor, alerts)


def insert_alerts(cursor, alerts: list[tuple]) -> None:
    cursor.executemany(
        "INSERT INTO alerts (oem, vehicle_id, kind, ts, lat, lon, detail, ref) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
        alerts,
    )


def flag_stale(conn: psycopg.Connection, seconds: int) -> int:
    """Alert once for each vehicle not heard from for this long.

    Time is measured from when we last heard from it, not by the device clock.
    """
    with conn.transaction(), conn.cursor() as cursor:
        silent = cursor.execute(
            "UPDATE vehicle_state SET stale = true, "
            "version = nextval('vehicle_state_version') "
            "WHERE NOT stale AND updated_at < now() - make_interval(secs => %s) "
            "RETURNING oem, vehicle_id, ts, lat, lon",
            (seconds,),
        ).fetchall()
        detail = f"no data for {seconds} s"
        insert_alerts(
            cursor,
            [(o, v, "stale", ts, lat, lon, detail, "") for o, v, ts, lat, lon in silent],
        )
    return len(silent)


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


def catching_up(messages: list[Message]) -> bool:
    oldest_allowed = (time.time() - BACKLOG_SECONDS) * 1000
    return any(message.timestamp()[1] < oldest_allowed for message in messages)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    load_dotenv()
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ.get("CANONICAL_TOPIC", "canonical.events")
    ensure_topic(AdminClient({"bootstrap.servers": servers}), topic, keep_forever=True)

    stale_after = int(os.environ.get("STALE_SECONDS", "60"))
    stopping = stop_requested()
    with connect() as conn:
        consumer = create_consumer(servers, group="analyzer")
        consumer.subscribe([topic])
        logger.info("reading %s", topic)
        next_check = time.monotonic() + STALE_CHECK_SECONDS
        try:
            while not stopping():
                messages = consumer.consume(BATCH_SIZE, timeout=BATCH_WAIT_SECONDS)
                if messages:
                    raise_for_errors(messages)
                    analyze(conn, parse(messages))
                    commit_batch(consumer, messages)  # after the database
                # A backlog would look like silence, so wait until none is seen
                # for a while. Without partitions we cannot see one.
                now = time.monotonic()
                if catching_up(messages) or not consumer.assignment():
                    next_check = now + STALE_CHECK_SECONDS
                elif now >= next_check:
                    next_check = now + STALE_CHECK_SECONDS
                    flag_stale(conn, stale_after)
        finally:
            consumer.close()


if __name__ == "__main__":
    main()
