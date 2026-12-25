"""Convert Voltra payloads (nested JSON, metric units) to canonical events.

Voltra always sends every field, so a missing one means the format has changed:
that raises an error instead of being stored as a null reading. An explicit null
in a sensor reading is accepted.
"""

import json
from datetime import datetime

from meridian.canonical import CanonicalEvent, event_id_for, make_idempotency_key

# Fixed until mappings move to the database (Milestone 2).
MAPPING_VERSION = 1


def to_canonical(raw: bytes, received_at: datetime) -> CanonicalEvent:
    payload = json.loads(raw)
    vehicle_id = payload["vehicle"]["id"]
    ts = datetime.fromisoformat(payload["msg"]["time"])
    key = make_idempotency_key("voltra", vehicle_id, ts, payload["msg"]["seq"])
    return CanonicalEvent(
        event_id=event_id_for(key),
        idempotency_key=key,
        oem="voltra",
        vehicle_id=vehicle_id,
        ts=ts,
        lat=payload["position"]["latitude"],
        lon=payload["position"]["longitude"],
        speed_kmh=payload["motion"]["speedKmh"],
        heading_deg=payload["position"]["headingDeg"],
        odometer_km=payload["motion"]["odometerKm"],
        fuel_pct=None,  # electric vehicles only
        battery_pct=payload["ev"]["batteryPct"],
        engine_temp_c=payload["ev"]["motorTempC"],
        ignition_on=payload["status"]["ignition"],
        mapping_version=MAPPING_VERSION,
        received_at=received_at,
    )
