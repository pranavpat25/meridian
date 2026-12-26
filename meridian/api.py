"""HTTP API behind the dashboard.

No user accounts (out of scope for v1). It listens on localhost only. Changes
need an X-Meridian header, which another website cannot send without CORS
permission, and unknown Host names are refused.
"""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from psycopg.errors import UniqueViolation
from pydantic import BaseModel, Field

from meridian import agent, live, trips
from meridian.db import connect
from meridian.providers import get_provider

ALLOWED_HOSTS = ["localhost", "127.0.0.1", "api", "testserver"]
DASHBOARD_DIR = Path(os.environ.get("DASHBOARD_DIR", "dashboard/dist"))


def database():
    with connect() as conn:
        yield conn


def from_dashboard(x_meridian: str | None = Header(default=None)):
    if x_meridian is None:
        raise HTTPException(403, "missing X-Meridian header")


class Zone(BaseModel):
    """A circular geofence."""

    name: str = Field(min_length=1, max_length=100, pattern=r"^[^\x00]*$")
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    radius_m: float = Field(ge=20, le=50_000)


def as_dicts(cursor) -> list[dict]:
    names = [column.name for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


router = APIRouter(prefix="/api")


@router.get("/vehicles")
def vehicles(conn=Depends(database)):
    return live.changed_since(conn, 0)


@router.get("/trips")
def vehicle_trips(
    oem: str,
    vehicle_id: str,
    hours: int = Query(24, ge=1, le=720),
    conn=Depends(database),
):
    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    return trips.trips(conn, oem, vehicle_id, since)


@router.get("/geofences")
def geofences(conn=Depends(database)):
    rows = conn.execute(
        "SELECT id, name, ST_AsGeoJSON(area)::json FROM geofences ORDER BY name"
    )
    return [{"id": i, "name": n, "area": area} for i, n, area in rows]


@router.post("/geofences", status_code=201, dependencies=[Depends(from_dashboard)])
def add_geofence(zone: Zone, conn=Depends(database)):
    try:
        row = conn.execute(
            "INSERT INTO geofences (name, area) VALUES (%(name)s, ST_Buffer("
            "ST_SetSRID(ST_MakePoint(%(lon)s, %(lat)s), 4326)::geography, "
            "%(radius_m)s)) RETURNING id",
            zone.model_dump(),
        ).fetchone()
    except UniqueViolation:
        raise HTTPException(409, "a geofence with that name exists")
    return {"id": row[0]}


@router.delete("/geofences/{geofence_id}", dependencies=[Depends(from_dashboard)])
def delete_geofence(geofence_id: int, conn=Depends(database)):
    if not conn.execute("DELETE FROM geofences WHERE id = %s", (geofence_id,)).rowcount:
        raise HTTPException(404, "no such geofence")
    return {"status": "deleted"}


@router.get("/alerts")
def alerts(limit: int = Query(50, ge=1, le=500), conn=Depends(database)):
    return as_dicts(
        conn.execute("SELECT * FROM alerts ORDER BY id DESC LIMIT %s", (limit,))
    )


@router.get("/quarantine")
def quarantine_summary(conn=Depends(database)):
    rows = as_dicts(
        conn.execute(
            "SELECT oem, "
            "count(*) FILTER (WHERE status = 'pending') AS pending, "
            "count(*) FILTER (WHERE status = 'replayed') AS replayed, "
            "max(id) AS newest FROM quarantine GROUP BY oem ORDER BY oem"
        )
    )
    for row in rows:
        samples = conn.execute(
            "SELECT payload, reason FROM quarantine WHERE oem = %s "
            "AND status = 'pending' ORDER BY id DESC LIMIT 3",
            (row["oem"],),
        ).fetchall()
        row["samples"] = [
            {"payload": bytes(p).decode(errors="replace")[:500], "reason": r}
            for p, r in samples
        ]
    return rows


@router.post("/quarantine/{oem}/propose", dependencies=[Depends(from_dashboard)])
def propose(oem: str, conn=Depends(database)):
    return {"id": agent.create_proposal(conn, oem, get_provider())}


@router.get("/proposals")
def proposals(conn=Depends(database)):
    return as_dicts(
        conn.execute("SELECT * FROM proposals ORDER BY id DESC LIMIT 50")
    )


@router.post("/proposals/{proposal_id}/approve", dependencies=[Depends(from_dashboard)])
def approve(proposal_id: int, conn=Depends(database)):
    return {"mapping_version": agent.approve(conn, proposal_id)}


@router.post("/proposals/{proposal_id}/reject", dependencies=[Depends(from_dashboard)])
def reject(proposal_id: int, conn=Depends(database)):
    agent.reject(conn, proposal_id)
    return {"status": "rejected"}


def create_app() -> FastAPI:
    app = FastAPI(title="Meridian API")
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=ALLOWED_HOSTS)

    @app.exception_handler(agent.ProposalError)
    def proposal_error(request: Request, error: agent.ProposalError):
        return JSONResponse({"detail": str(error)}, status_code=409)

    @app.get("/health")
    def health(conn=Depends(database)):
        conn.execute("SELECT 1")
        return {"status": "ok"}

    app.include_router(router)
    app.include_router(live.router)
    if DASHBOARD_DIR.is_dir():
        app.mount("/", StaticFiles(directory=DASHBOARD_DIR, html=True))
    return app


app = create_app()
