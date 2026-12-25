"""Milestone 1: an event posted to the API ends up in the database.

Needs the whole Compose stack. It leaves a few rows with vehicle ids starting
"e2e-" in the development database, and their raw payload in the stream.
"""

import json
import os
import time
import urllib.request
import uuid
from datetime import datetime, timezone

import pytest
from dotenv import load_dotenv

from meridian.db import connect
from simulators.voltra import simulate


def post(body: bytes) -> int:
    url = f"http://127.0.0.1:{os.environ.get('INGEST_PORT', '8000')}/v1/ingest/voltra"
    with urllib.request.urlopen(url, data=body, timeout=15) as response:
        return response.status


@pytest.mark.integration
def test_posted_event_is_stored_once():
    load_dotenv()
    payload = next(simulate(1, 1, 5, 1, datetime.now(timezone.utc)))
    payload["vehicle"]["id"] = vehicle = f"e2e-{uuid.uuid4().hex}"
    marker = {**payload, "msg": {**payload["msg"], "seq": 2}}
    first = json.dumps(payload).encode()

    with connect() as conn:

        def stored():
            return conn.execute(
                "SELECT idempotency_key FROM canonical_events WHERE vehicle_id = %s",
                [vehicle],
            ).fetchall()

        def wait_for(rows):
            deadline = time.monotonic() + 30
            while len(stored()) < rows and time.monotonic() < deadline:
                time.sleep(0.2)
            assert len(stored()) == rows

        assert post(first) == 202
        wait_for(1)
        # Send the same payload again, then a second one. Same vehicle means the
        # same canonical partition, but not the same raw one, so allow a moment
        # for the repeat to arrive after the second event is stored.
        assert post(first) == 202
        assert post(json.dumps(marker).encode()) == 202
        wait_for(2)
        time.sleep(2)
        assert len(stored()) == 2
