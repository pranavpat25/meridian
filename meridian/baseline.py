"""The simple baseline: match source field names to canonical names.

No unit conversion, no knowledge of what values mean. It exists so the LLM has
something honest to be compared with.
"""

import csv
import json
import re
from difflib import SequenceMatcher

NAMES = {
    "vehicle_id": ["vehicleid", "vehicle", "id"],
    "ts": ["ts", "time", "timestamp"],
    "seq": ["seq", "sequence"],
    "lat": ["lat", "latitude"],
    "lon": ["lon", "longitude"],
    "speed_kmh": ["speed", "speedkmh"],
    "heading_deg": ["heading", "headingdeg"],
    "odometer_km": ["odometer", "odometerkm"],
    "fuel_pct": ["fuel", "fuelpct"],
    "battery_pct": ["battery", "batterypct"],
    "engine_temp_c": ["enginetemp", "enginetempc"],
    "ignition_on": ["ignition", "ignitionon"],
}
THRESHOLD = 0.6


def leaves(value: object, prefix: str = "") -> dict[str, object]:
    """Nested JSON as {"a.b.c": value}."""
    if not isinstance(value, dict):
        return {prefix: value}
    found = {}
    for key, child in value.items():
        found |= leaves(child, f"{prefix}.{key}" if prefix else key)
    return found


def similarity(path: str, names: list[str]) -> float:
    leaf = re.sub(r"[^a-z]", "", path.split(".")[-1].lower())
    return max(SequenceMatcher(None, leaf, name).ratio() for name in names)


def guess_time_format(value: object) -> str:
    if isinstance(value, (int, float)):
        return "epoch_ms" if value > 1e11 else "epoch_s"
    return "iso8601"


def propose(samples: list[str]) -> dict:
    """A spec for the first JSON sample. CSV without names cannot be matched."""
    for sample in samples:
        try:
            record = json.loads(sample)
        except ValueError:
            continue
        if isinstance(record, dict):
            break
    else:
        columns = next(csv.reader([samples[0]]))
        record = {f"c{i}": value for i, value in enumerate(columns)}
        return build(record, "csv", list(record))
    return build(leaves(record), "json", None)


def build(record: dict, format: str, columns: list[str] | None) -> dict:
    scored = sorted(
        (
            (similarity(path, names), target, path)
            for path in record
            for target, names in NAMES.items()
        ),
        key=lambda item: -item[0],
    )
    fields, used = {}, set()
    for score, target, path in scored:
        if score >= THRESHOLD and target not in fields and path not in used:
            fields[target] = {"path": path}
            used.add(path)
    if "ts" in fields:
        fields["ts"]["time_format"] = guess_time_format(record[fields["ts"]["path"]])
    return {"format": format, "columns": columns, "fields": fields}
