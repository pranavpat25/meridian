import json
from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from meridian.mappings import (
    CONVERSIONS,
    MappingSpec,
    adapter,
    apply_mapping,
    load_adapters,
    seed_mappings,
    seed_rows,
)
from meridian.migrate import migrate

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def spec(**changes):
    data = {
        "format": "json",
        "fields": {
            "vehicle_id": {"path": "id"},
            "ts": {"path": "t", "time_format": "iso8601"},
            "seq": {"path": "n"},
        },
    }
    return {**data, **changes}


def with_fields(**fields):
    return MappingSpec.model_validate(spec(fields={**spec()["fields"], **fields}))


def run(mapping, **record):
    raw = json.dumps({"id": "v1", "t": NOW.isoformat(), "n": 1, **record}).encode()
    return apply_mapping(mapping, 1, "acme", raw, NOW)


@pytest.mark.parametrize(
    "unit, source, expected",
    [
        ("mph", 60, 96.56064),
        ("miles", 1, 1.609344),
        ("fahrenheit", 212, 100),
        ("gallons", 1, 3.785411784),
    ],
)
def test_unit_conversions(unit, source, expected):
    assert CONVERSIONS[unit](source) == pytest.approx(expected)


def test_converted_field_and_percentage():
    mapping = with_fields(
        speed_kmh={"path": "mph", "unit": "mph"},
        fuel_pct={"path": "fuel", "unit": "gallons", "percent_of": "tank"},
    )
    event = run(mapping, mph=10, fuel=3, tank=12)
    assert event.speed_kmh == pytest.approx(16.09344)
    assert event.fuel_pct == pytest.approx(25)


@pytest.mark.parametrize("value", ["60", True])
def test_conversion_needs_a_real_number(value):
    with pytest.raises(ValueError, match="expected a number"):
        run(with_fields(speed_kmh={"path": "mph", "unit": "mph"}), mph=value)


def test_whole_number_ids_and_digit_sequences_are_read():
    event = run(with_fields(), id=1234, n="007")
    assert event.vehicle_id == "1234"
    assert event.idempotency_key == run(with_fields(), id="1234", n=7).idempotency_key


@pytest.mark.parametrize(
    "changes",
    [{"id": 12.5}, {"id": True}, {"n": "1.0"}, {"n": "-1"}, {"n": ""}, {"n": "²"},
     {"n": 1.0}, {"n": True}],
)
def test_other_types_of_id_and_sequence_are_refused(changes):
    with pytest.raises(ValueError):
        run(with_fields(), **changes)


def test_zero_capacity_is_refused():
    mapping = with_fields(fuel_pct={"path": "fuel", "percent_of": "tank"})
    with pytest.raises(ValueError, match="capacity"):
        run(mapping, fuel=1, tank=0)


@pytest.mark.parametrize(
    "changes",
    [
        {"fields": {"vehicle_id": {"path": "id"}}},
        {"fields": {**spec()["fields"], "color": {"path": "c"}}},
        {"fields": {**spec()["fields"], "lat": {"path": "x", "unit": "mph"}}},
        {"fields": {**spec()["fields"], "ts": {"path": "t"}}},
        {"format": "csv"},
        {"format": "csv", "columns": ["id", "t"]},
        {"code": "import os"},
    ],
    ids=["missing", "unknown-target", "wrong-unit", "no-time-format",
         "csv-without-columns", "unknown-column", "extra-key"],
)
def test_invalid_specs_are_refused(changes):
    with pytest.raises(ValidationError):
        MappingSpec.model_validate(spec(**changes))


def test_newest_version_wins_and_older_data_still_reads():
    old = with_fields(speed_kmh={"path": "speed"})
    new = with_fields(speed_kmh={"path": "velocity"})
    convert = adapter("acme", [(1, old), (2, new)])
    base = {"id": "v1", "t": NOW.isoformat(), "n": 1}
    for record, version in (({"velocity": 1}, 2), ({"speed": 1}, 1)):
        event = convert(json.dumps({**base, **record}).encode(), NOW)
        assert event.mapping_version == version


def test_missing_mapping_files_are_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        seed_rows(tmp_path)


@pytest.mark.integration
def test_shipped_mappings_are_seeded_once_and_load(empty_db):
    migrate(empty_db)
    assert seed_mappings(empty_db) >= 1
    assert seed_mappings(empty_db) == 0
    assert "voltra" in load_adapters(empty_db)


@pytest.mark.parametrize(
    "ts",
    [datetime(1999, 12, 31, tzinfo=timezone.utc), NOW + timedelta(hours=25),
     NOW + timedelta(minutes=10)],
    ids=["before-2000", "in-the-future", "ten-minutes-ahead"],
)
def test_implausible_device_time_is_refused(ts):
    with pytest.raises(ValueError, match="implausible"):
        run(with_fields(), t=ts.isoformat())


def test_a_slightly_fast_clock_is_accepted():
    assert run(with_fields(), t=(NOW + timedelta(minutes=2)).isoformat()).ts > NOW


def test_old_buffered_data_is_accepted():
    assert run(with_fields(), t=(NOW - timedelta(days=90)).isoformat()).ts < NOW
