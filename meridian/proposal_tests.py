"""Test a proposed mapping on sample payloads before a person sees it."""

import math
from collections import Counter
from datetime import datetime, timezone
from statistics import median

from meridian.canonical import CanonicalEvent
from meridian.mappings import MappingSpec, apply_mapping
from meridian.stream import describe

MIN_PARSE_RATE = 0.9
RANGES = {
    "speed_kmh": (0, 250),
    "engine_temp_c": (-40, 200),
    "odometer_km": (0, 2_000_000),
}
MAX_IMPLIED_KMH = 300


def gps_km(a: CanonicalEvent, b: CanonicalEvent) -> float:
    """Distance between two positions, good enough for a sanity check."""
    north = (b.lat - a.lat) * 111.2
    east = (b.lon - a.lon) * 111.2 * math.cos(math.radians(a.lat))
    return math.hypot(north, east)


def movement_checks(events: list[CanonicalEvent]) -> list[dict]:
    """Compare consecutive positions with reported speed and odometer.

    A missed unit conversion shows up as a ratio near 1.6 (miles).
    """
    by_vehicle: dict[str, list[CanonicalEvent]] = {}
    for event in events:
        if event.lat is not None:
            by_vehicle.setdefault(event.vehicle_id, []).append(event)

    implied, speed_ratios, odometer_ratios = [], [], []
    for track in by_vehicle.values():
        track.sort(key=lambda e: e.ts)
        for before, after in zip(track, track[1:]):
            seconds = (after.ts - before.ts).total_seconds()
            if not 0 < seconds <= 60:
                continue
            km = gps_km(before, after)
            implied.append(km / seconds * 3600)
            if km < 0.02:
                continue  # too little movement to compare
            if after.speed_kmh:
                speed_ratios.append(implied[-1] / after.speed_kmh)
            if before.odometer_km is not None and after.odometer_km is not None:
                driven = after.odometer_km - before.odometer_km
                if driven > 0:
                    odometer_ratios.append(km / driven)

    checks = []
    if implied:
        checks.append(check("positions move plausibly", median(implied),
                            median(implied) <= MAX_IMPLIED_KMH, "km/h between points"))
    for name, ratios in (("speed", speed_ratios), ("odometer", odometer_ratios)):
        if len(ratios) >= 3:
            ratio = median(ratios)
            checks.append(check(f"{name} agrees with GPS", ratio,
                                0.7 <= ratio <= 1.3, "GPS distance / reported"))
    return checks


def check(name: str, value: float, ok: bool, meaning: str) -> dict:
    return {"name": name, "value": round(value, 2), "ok": ok, "meaning": meaning}


def test_spec(spec: MappingSpec, oem: str, samples: list[tuple[bytes, datetime]]):
    """Return a JSON-ready report. samples are (payload, received_at) pairs."""
    events, errors = [], Counter()
    for raw, received_at in samples:
        try:
            events.append(apply_mapping(spec, 1, oem, raw, received_at))
        except Exception as error:
            errors[describe(error)[:200]] += 1

    checks = []
    fields = {}
    for target in spec.fields:
        if target in ("seq", "ts"):
            continue
        values = [getattr(event, target) for event in events]
        present = [v for v in values if v is not None]
        fields[target] = {"nulls": len(values) - len(present)}
        if present and isinstance(present[0], float):
            fields[target] |= {"min": min(present), "max": max(present)}
        if target in RANGES and present:
            low, high = RANGES[target]
            worst = max(present) if max(present) > high else min(present)
            checks.append(
                check(f"{target} in range", worst, low <= worst <= high,
                      f"expected {low} to {high}")
            )
        if events and not present:
            checks.append(check(f"{target} has values", 0, False, "always null"))

    by_key: dict[str, set] = {}
    for event in events:
        content = event.model_dump(exclude={"received_at"})
        by_key.setdefault(event.idempotency_key, set()).add(str(content))
    clashes = sum(len(contents) > 1 for contents in by_key.values())
    checks.append(check("keys are unique", clashes, clashes == 0,
                        "keys shared by different events"))
    checks += movement_checks(events)

    rate = len(events) / len(samples) if samples else 0.0
    return {
        "samples": len(samples),
        "parsed": len(events),
        "parse_rate": round(rate, 3),
        "errors": dict(errors.most_common(5)),
        "fields": fields,
        "checks": checks,
        "unmapped": sorted({"lat", "lon", "speed_kmh"} - set(spec.fields)),
        "example": events[0].model_dump(mode="json") if events else None,
        "tested_at": datetime.now(timezone.utc).isoformat(),
        "passed": rate >= MIN_PARSE_RATE and all(c["ok"] for c in checks),
    }


test_spec.__test__ = False  # not a pytest test, despite the name
