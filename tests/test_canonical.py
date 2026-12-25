import uuid
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from meridian.canonical import CanonicalEvent

REQUIRED = [
    "event_id",
    "idempotency_key",
    "oem",
    "vehicle_id",
    "ts",
    "mapping_version",
    "received_at",
]


def event_data(**changes):
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    data = {
        "event_id": uuid.uuid4(),
        "idempotency_key": "voltra:v1:2026-01-01T12:00:00Z:1",
        "oem": "voltra",
        "vehicle_id": "v1",
        "ts": now,
        "lat": 12.97,
        "lon": 77.59,
        "speed_kmh": 42.0,
        "heading_deg": 90.0,
        "odometer_km": 1000.0,
        "battery_pct": 80.0,
        "engine_temp_c": 30.0,
        "ignition_on": True,
        "mapping_version": 1,
        "received_at": now,
    }
    return {**data, **changes}


def test_ev_event_has_no_fuel():
    event = CanonicalEvent(**event_data())
    assert event.battery_pct == 80.0
    assert event.fuel_pct is None


def test_fuel_vehicle_has_no_battery():
    event = CanonicalEvent(**event_data(fuel_pct=55, battery_pct=None))
    assert event.fuel_pct == 55


def test_all_readings_may_be_missing():
    data = {key: value for key, value in event_data().items() if key in REQUIRED}
    event = CanonicalEvent(**data)
    assert event.lat is None and event.speed_kmh is None


@pytest.mark.parametrize("field", REQUIRED)
def test_required_fields(field):
    data = event_data()
    del data[field]
    with pytest.raises(ValidationError):
        CanonicalEvent(**data)


@pytest.mark.parametrize("field", ["idempotency_key", "oem", "vehicle_id"])
def test_empty_text_is_rejected(field):
    with pytest.raises(ValidationError):
        CanonicalEvent(**event_data(**{field: ""}))


@pytest.mark.parametrize("field", ["lat", "lon"])
def test_half_a_position_is_rejected(field):
    with pytest.raises(ValidationError, match="lat and lon"):
        CanonicalEvent(**event_data(**{field: None}))


@pytest.mark.parametrize(
    "field, value",
    [
        ("lat", -90.1),
        ("lat", 90.1),
        ("lon", -180.1),
        ("lon", 180.1),
        ("heading_deg", -1),
        ("heading_deg", 361),
        ("fuel_pct", -1),
        ("fuel_pct", 101),
        ("battery_pct", -1),
        ("battery_pct", 101),
        ("speed_kmh", -1),
        ("odometer_km", -1),
        ("mapping_version", 0),
        ("speed_kmh", float("nan")),
        ("engine_temp_c", float("inf")),
    ],
)
def test_impossible_values_are_rejected(field, value):
    with pytest.raises(ValidationError):
        CanonicalEvent(**event_data(**{field: value}))


def test_unlikely_but_possible_values_are_kept():
    # Flagging these is the job of the anomaly rules (Milestone 4).
    assert CanonicalEvent(**event_data(speed_kmh=900)).speed_kmh == 900


def test_unknown_field_is_rejected():
    with pytest.raises(ValidationError):
        CanonicalEvent(**event_data(speed_mph=30))


@pytest.mark.parametrize("field", ["ts", "received_at"])
def test_timestamp_without_timezone_is_rejected(field):
    with pytest.raises(ValidationError):
        CanonicalEvent(**event_data(**{field: datetime(2026, 1, 1, 12, 0)}))


def test_offset_is_converted_to_utc():
    india = timezone(timedelta(hours=5, minutes=30))
    event = CanonicalEvent(**event_data(ts=datetime(2026, 1, 1, 17, 30, tzinfo=india)))
    assert event.ts.utcoffset() == timedelta(0)
    assert (event.ts.hour, event.ts.minute) == (12, 0)


def test_event_cannot_be_changed():
    event = CanonicalEvent(**event_data())
    with pytest.raises(ValidationError):
        event.speed_kmh = 0
