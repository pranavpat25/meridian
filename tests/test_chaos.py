"""Kill services while events flow in: none may be lost or stored twice.

Run with scripts/chaos.sh. It stops containers, so it refuses to run otherwise.
"""

import json
import os
import subprocess
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from dotenv import load_dotenv

from meridian.db import connect
from simulators.fleet import post
from simulators.voltra import Vehicle

pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(
        os.environ.get("CHAOS") != "1", reason="kills containers: scripts/chaos.sh"
    ),
]

VEHICLES = 50
BATCHES = 400
BATCH_SIZE = 100  # 40,000 events
UNKNOWN = 200  # payloads no mapping can read
VICTIMS = ["writer", "normalizer", "analyzer", "quarantine", "ingest", "redpanda",
           "postgres", "writer", "normalizer"]


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True)


def payloads(run: str):
    """BATCHES lists of JSON lines. Every event is different."""
    fleet = [Vehicle(n, 1) for n in range(1, VEHICLES + 1)]
    start = datetime.now(timezone.utc) - timedelta(seconds=BATCHES * BATCH_SIZE)
    for batch in range(BATCHES):
        lines = []
        for i in range(BATCH_SIZE):
            seq = batch * BATCH_SIZE + i
            vehicle = fleet[seq % VEHICLES]
            data = vehicle.payload(seq, start + timedelta(seconds=seq))
            data["vehicle"]["id"] = f"{run}-{vehicle.id}"
            lines.append(json.dumps(data))
        yield lines


def send(run: str, url: str, sent: threading.Event, errors: list) -> None:
    try:
        for number, lines in enumerate(payloads(run)):
            post(f"{url}/v1/ingest/voltra", lines, attempts=200)
            if number % 10 == 0:  # a client resending what was already accepted
                post(f"{url}/v1/ingest/voltra", lines, attempts=200)
            if number % 2 == 0:
                unknown = json.dumps({"run": run, "n": number // 2})
                post(f"{url}/v1/ingest/{run}", [unknown], attempts=200)
            time.sleep(0.1)  # keep the load running while services die
    except Exception as error:
        errors.append(error)
    finally:
        sent.set()


def test_no_event_is_lost_or_duplicated():
    load_dotenv()  # keeps the ports scripts/isolated.sh has set
    run = f"chaos{uuid.uuid4().hex[:8]}"
    url = f"http://127.0.0.1:{os.environ['INGEST_PORT']}"
    sent, errors = threading.Event(), []
    sender = threading.Thread(target=send, args=(run, url, sent, errors))
    started = time.monotonic()
    sender.start()

    kills = []
    for victim in VICTIMS:
        time.sleep(4)
        if sent.is_set():
            break
        compose("kill", victim)  # SIGKILL: no chance to tidy up
        time.sleep(2)
        compose("up", "-d", "--no-deps", victim)
        kills.append(victim)
    sender.join(timeout=600)
    assert not errors and sent.is_set(), errors
    assert kills == VICTIMS, f"load ended before every kill: {kills}"
    sending_seconds = time.monotonic() - started

    total = BATCHES * BATCH_SIZE

    def counts():
        with connect() as conn:
            rows, keys = conn.execute(
                "SELECT count(*), count(DISTINCT idempotency_key) "
                "FROM canonical_events WHERE vehicle_id LIKE %s",
                [f"{run}-%"],
            ).fetchone()
            parked = conn.execute(
                "SELECT count(DISTINCT payload) FROM quarantine WHERE oem = %s", [run]
            ).fetchone()[0]
            latest = conn.execute(
                "SELECT count(*) FROM vehicle_state s JOIN (SELECT vehicle_id, "
                "max(ts) AS ts FROM canonical_events WHERE vehicle_id LIKE %s "
                "GROUP BY vehicle_id) e USING (vehicle_id, ts)",
                [f"{run}-%"],
            ).fetchone()[0]
        return rows, keys, parked, latest

    expected = (total, total, UNKNOWN, VEHICLES)
    drain_started = time.monotonic()
    found = counts()
    while found != expected and time.monotonic() - drain_started < 300:
        time.sleep(2)
        found = counts()

    print(
        f"\nsent {total} events + {UNKNOWN} unknown in {sending_seconds:.0f} s, "
        f"killed {', '.join(kills)}\nrows {found[0]}, distinct keys {found[1]}, "
        f"quarantined {found[2]}, vehicles up to date {found[3]}; "
        f"caught up {time.monotonic() - drain_started:.0f} s after the last send"
    )
    assert found == expected
