"""Vehicle positions for the dashboard: a snapshot and a WebSocket feed."""

import asyncio
import os
from urllib.parse import urlsplit

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from fastapi.concurrency import run_in_threadpool
from fastapi.encoders import jsonable_encoder
from psycopg.rows import dict_row

from meridian.db import connect

POLL_SECONDS = float(os.environ.get("LIVE_POLL_SECONDS", "0.25"))
LOCAL_HOSTS = {"localhost", "127.0.0.1", "api", "testserver"}

router = APIRouter()

VEHICLES = """
SELECT v.oem, v.vehicle_id, v.ts, v.lat, v.lon, v.speed_kmh, v.heading_deg,
       v.fuel_pct, v.battery_pct, v.ignition_on, v.stale, v.version,
       a.kind AS alert, a.created_at AS alert_at
FROM vehicle_state v
LEFT JOIN LATERAL (  -- the newest alert of the last two minutes
    SELECT kind, created_at FROM alerts
    WHERE alerts.oem = v.oem AND alerts.vehicle_id = v.vehicle_id
      AND created_at > now() - interval '2 minutes'
    ORDER BY created_at DESC LIMIT 1
) a ON true
WHERE v.version > %s
ORDER BY v.version
"""


def changed_since(conn, version: int) -> list[dict]:
    with conn.cursor(row_factory=dict_row) as cursor:
        return cursor.execute(VEHICLES, (version,)).fetchall()


def allowed_origin(origin: str | None) -> bool:
    """Browsers always send Origin; refuse other sites reading the feed."""
    return origin is None or urlsplit(origin).hostname in LOCAL_HOSTS


@router.websocket("/ws/vehicles")
async def vehicles_socket(websocket: WebSocket):
    if not allowed_origin(websocket.headers.get("origin")):
        await websocket.close(code=1008)
        return
    await websocket.accept()
    conn = await run_in_threadpool(connect)
    version = 0  # the first message is therefore a full snapshot
    try:
        while True:
            vehicles = await run_in_threadpool(changed_since, conn, version)
            if vehicles:
                version = vehicles[-1]["version"]
                await websocket.send_json(jsonable_encoder({"vehicles": vehicles}))
            # Waiting on the socket notices a client that has gone away.
            try:
                await asyncio.wait_for(websocket.receive_text(), POLL_SECONDS)
            except TimeoutError:
                pass
    except WebSocketDisconnect:
        pass
    finally:
        conn.close()
