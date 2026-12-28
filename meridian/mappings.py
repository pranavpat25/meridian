"""Turn raw payloads into canonical events using a declarative mapping spec.

A spec is data, never code: it can only name source fields, pick a time format
and apply one of the unit conversions listed here. That keeps a spec written by
an LLM harmless.
"""

import csv
import json
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Literal

import psycopg
from pydantic import BaseModel, ConfigDict, model_validator
from psycopg.types.json import Jsonb

from meridian.canonical import CanonicalEvent, event_id_for, make_idempotency_key

SEED_DIR = Path(__file__).resolve().parent.parent / "db" / "mappings"

# Source unit -> canonical unit (km/h, km, Celsius, litres).
CONVERSIONS: dict[str, Callable[[float], float]] = {
    "mph": lambda v: v * 1.609344,
    "miles": lambda v: v * 1.609344,
    "fahrenheit": lambda v: (v - 32) * 5 / 9,
    "gallons": lambda v: v * 3.785411784,
}
# Device clocks outside this window are wrong, not just late.
EARLIEST_TIME = datetime(2000, 1, 1, tzinfo=timezone.utc)
# A time ahead of ours hides the vehicle's later events from the analyzer until
# the real time catches up, so this must stay short.
MAX_CLOCK_SKEW = timedelta(minutes=5)

TARGET_UNITS = {
    "speed_kmh": {"mph"},
    "odometer_km": {"miles"},
    "engine_temp_c": {"fahrenheit"},
    "fuel_pct": {"gallons"},
}
NUMERIC = {
    "lat",
    "lon",
    "speed_kmh",
    "heading_deg",
    "odometer_km",
    "fuel_pct",
    "battery_pct",
    "engine_temp_c",
}
TARGETS = NUMERIC | {"vehicle_id", "ts", "seq", "ignition_on"}
REQUIRED_TARGETS = {"vehicle_id", "ts", "seq"}


class FieldRule(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    path: str  # "a.b.c" for JSON, a column name for CSV
    unit: Literal["mph", "miles", "fahrenheit", "gallons"] | None = None
    # ts only: "iso8601", "epoch_ms", "epoch_s" or a strptime pattern.
    time_format: str | None = None
    # fuel_pct or battery_pct only: the capacity field, to make a percentage.
    percent_of: str | None = None


class MappingSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    format: Literal["json", "csv"]
    columns: list[str] | None = None  # CSV only, in order
    fields: dict[str, FieldRule]

    @model_validator(mode="after")
    def check(self):
        if unknown := set(self.fields) - TARGETS:
            raise ValueError(f"unknown target fields: {sorted(unknown)}")
        if missing := REQUIRED_TARGETS - set(self.fields):
            raise ValueError(f"missing target fields: {sorted(missing)}")
        if (self.format == "csv") != bool(self.columns):
            raise ValueError("columns are required for CSV and only for CSV")
        for target, rule in self.fields.items():
            if rule.unit and rule.unit not in TARGET_UNITS.get(target, ()):
                raise ValueError(f"{target} cannot use unit {rule.unit}")
            if (rule.time_format is not None) != (target == "ts"):
                raise ValueError("time_format is required for ts and only for ts")
            if rule.percent_of and target not in ("fuel_pct", "battery_pct"):
                raise ValueError(f"{target} cannot be a percentage of a capacity")
            if self.columns:
                for name in filter(None, (rule.path, rule.percent_of)):
                    if name not in self.columns:
                        raise ValueError(f"{name} is not a column")
        return self


def parse_record(spec: MappingSpec, raw: bytes) -> object:
    if spec.format == "json":
        return json.loads(raw)
    rows = list(csv.reader([raw.decode()], strict=True))
    if len(rows) != 1 or len(rows[0]) != len(spec.columns):
        raise ValueError(f"expected {len(spec.columns)} CSV columns")
    # An empty CSV cell is a null reading.
    return {name: value or None for name, value in zip(spec.columns, rows[0])}


def lookup(record: object, spec: MappingSpec, path: str) -> object:
    """A missing field raises: the format has probably changed."""
    for key in path.split(".") if spec.format == "json" else [path]:
        record = record[key]
    return record


def number(value: object, csv_text: bool) -> float:
    if csv_text:
        return float(value)
    if type(value) not in (int, float):
        raise ValueError(f"expected a number, got {type(value).__name__}")
    return value


def parse_time(value: object, time_format: str) -> datetime:
    if time_format in ("epoch_ms", "epoch_s"):
        seconds = float(value) / (1000 if time_format == "epoch_ms" else 1)
        return datetime.fromtimestamp(seconds, timezone.utc)
    if not isinstance(value, str):
        raise TypeError("time must be text")
    if time_format == "iso8601":
        return datetime.fromisoformat(value)
    return datetime.strptime(value, time_format)


def read_field(record: object, spec: MappingSpec, target: str) -> object:
    rule = spec.fields[target]
    value = lookup(record, spec, rule.path)
    if value is None:
        return None
    is_csv = spec.format == "csv"
    if target == "ts":
        return parse_time(value, rule.time_format)
    if target == "seq":
        digits = isinstance(value, str) and value.isascii() and value.isdigit()
        return int(value) if is_csv or digits else value
    if target == "vehicle_id":
        return str(value) if type(value) is int else value  # not a bool or float
    if target == "ignition_on":
        return {"1": True, "0": False}.get(value, value) if is_csv else value
    if rule.unit or rule.percent_of:
        value = number(value, is_csv)
        convert = CONVERSIONS.get(rule.unit, lambda v: v)
        value = convert(value)
        if rule.percent_of:
            capacity = convert(number(lookup(record, spec, rule.percent_of), is_csv))
            if capacity <= 0:
                raise ValueError("capacity must be positive")
            value = value / capacity * 100
        return value
    if is_csv and target in NUMERIC:
        return float(value)
    return value


def apply_mapping(
    spec: MappingSpec, version: int, oem: str, raw: bytes, received_at: datetime
) -> CanonicalEvent:
    record = parse_record(spec, raw)
    values = {target: read_field(record, spec, target) for target in spec.fields}
    seq, ts = values.pop("seq"), values["ts"]
    vehicle_id = values["vehicle_id"]
    key = make_idempotency_key(oem, vehicle_id, ts, seq)  # requires a timezone
    if not EARLIEST_TIME <= ts <= received_at + MAX_CLOCK_SKEW:
        raise ValueError(f"implausible device time {ts.isoformat()}")
    return CanonicalEvent(
        event_id=event_id_for(key),
        idempotency_key=key,
        oem=oem,
        mapping_version=version,
        received_at=received_at,
        **values,
    )


Adapter = Callable[[bytes, datetime], CanonicalEvent]


def adapter(oem: str, versions: list[tuple[int, MappingSpec]]) -> Adapter:
    """Try the newest version first, so a changed format still reads old data."""
    ordered = sorted(versions, key=lambda item: item[0], reverse=True)

    def convert(raw: bytes, received_at: datetime) -> CanonicalEvent:
        first_error = None
        for version, spec in ordered:
            try:
                return apply_mapping(spec, version, oem, raw, received_at)
            except Exception as error:
                first_error = first_error or error
        raise first_error

    return convert


def build_adapters(rows: list[tuple[str, int, dict]]) -> dict[str, Adapter]:
    by_oem: dict[str, list] = {}
    for oem, version, spec in rows:
        by_oem.setdefault(oem, []).append((version, MappingSpec.model_validate(spec)))
    return {oem: adapter(oem, versions) for oem, versions in by_oem.items()}


def seed_rows(directory: Path = SEED_DIR) -> list[tuple[str, int, dict]]:
    """The mappings shipped with the code, from files named <oem>.v<N>.json."""
    rows = []
    for path in sorted(directory.glob("*.json")):
        oem, version, _ = path.name.split(".")
        rows.append((oem, int(version.removeprefix("v")), json.loads(path.read_text())))
    if not rows:
        raise FileNotFoundError(f"no mapping files in {directory}")
    return rows


def seed_mappings(conn: psycopg.Connection) -> int:
    """Insert shipped mappings that are not in the database yet."""
    added = 0
    for oem, version, spec in seed_rows():
        added += conn.execute(
            "INSERT INTO mappings (oem, version, spec) VALUES (%s, %s, %s) "
            "ON CONFLICT DO NOTHING",
            (oem, version, Jsonb(spec)),
        ).rowcount
    return added


def load_adapters(conn: psycopg.Connection) -> dict[str, Adapter]:
    return build_adapters(
        conn.execute("SELECT oem, version, spec FROM mappings").fetchall()
    )
