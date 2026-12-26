"""Anomaly rules: compare a vehicle's previous state with its next event.

Pure functions, with limits chosen for the simulators; real fleets would need
their own.
"""

import math

from meridian.canonical import CanonicalEvent

MAX_ACCELERATION = 25  # km/h per second, about 0.7 g
MIN_SPEED_JUMP = 50  # km/h; ignores noise between very close reports
MAX_JUMP_SECONDS = 60
MAX_IMPLIED_KMH = 250
MIN_TELEPORT_KM = 0.5
MAX_LEVEL_DROP = 10  # percentage points of fuel or battery ...
DROP_SECONDS = 300  # ... within this time


def distance_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    lat1, lon1, lat2, lon2 = map(math.radians, (lat1, lon1, lat2, lon2))
    h = (
        math.sin((lat2 - lat1) / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371.0 * math.asin(math.sqrt(h))


def check(previous: dict, event: CanonicalEvent) -> list[tuple[str, str]]:
    """(kind, detail) for each rule broken. previous is a vehicle_state row."""
    found = []
    seconds = (event.ts - previous["ts"]).total_seconds()
    if seconds <= 0:
        return found

    before, after = previous["speed_kmh"], event.speed_kmh
    if before is not None and after is not None and seconds <= MAX_JUMP_SECONDS:
        change = abs(after - before)
        if change > MIN_SPEED_JUMP and change / seconds > MAX_ACCELERATION:
            found.append(("speed_jump", f"speed {before:.0f} → {after:.0f} km/h"))

    if seconds <= DROP_SECONDS:
        for column, label in (("fuel_pct", "fuel"), ("battery_pct", "battery")):
            before, after = previous[column], getattr(event, column)
            if before is not None and after is not None:
                if before - after > MAX_LEVEL_DROP:
                    detail = f"{label} {before:.0f}% → {after:.0f}%"
                    found.append(("level_drop", detail))

    if event.lat is not None and previous["lat"] is not None:
        elapsed = (event.ts - previous["position_ts"]).total_seconds()
        km = distance_km(previous["lat"], previous["lon"], event.lat, event.lon)
        if elapsed > 0 and km > MIN_TELEPORT_KM:
            if km / elapsed * 3600 > MAX_IMPLIED_KMH:
                found.append(("teleport", f"jumped {km:.1f} km in {elapsed:.0f} s"))
    return found
