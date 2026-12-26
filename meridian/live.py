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

VEHICLES = (
    "SELECT oem, vehicle_id, ts, lat, lon, speed_kmh, heading_deg, fuel_pct, "
    "battery_pct, ignition_on, version FROM vehicle_state "
    "WHERE version > %s ORDER BY version"
)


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
