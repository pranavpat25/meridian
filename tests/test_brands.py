"""Each simulator's output, read through its shipped mapping."""

from datetime import datetime, timezone

import pytest

from meridian.mappings import build_adapters, seed_rows
from simulators.ironhide import IronhideVehicle
from simulators.kestrel import KestrelVehicle
from simulators.voltra import Vehicle, encode, simulate

START = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
ADAPTERS = build_adapters(seed_rows())


def drive(vehicle_class):
    """A payload after some driving, and the true state of the vehicle."""
    vehicle = vehicle_class(1, 1)
    for _ in range(20):
        vehicle.drive(5)
    return vehicle, encode(vehicle.payload(21, START))


def check(oem, vehicle_class):
    vehicle, line = drive(vehicle_class)
    event = ADAPTERS[oem](line.encode(), START)
    assert (event.oem, event.vehicle_id, event.ts) == (oem, vehicle.id, START)
    lat, lon = vehicle.position()
    assert (event.lat, event.lon) == pytest.approx((lat, lon), abs=1e-5)
    assert event.speed_kmh == pytest.approx(vehicle.speed_kmh, abs=0.1)
    assert event.odometer_km == pytest.approx(vehicle.odometer_km, abs=0.01)
    assert event.ignition_on is True
    return vehicle, event


def test_voltra_is_electric():
    vehicle, event = check("voltra", Vehicle)
    assert event.battery_pct == pytest.approx(vehicle.battery_pct, abs=0.1)
    assert event.fuel_pct is None


def test_kestrel_is_converted_to_metric():
    vehicle, event = check("kestrel", KestrelVehicle)
    assert event.fuel_pct == pytest.approx(vehicle.battery_pct, abs=0.1)
    assert event.battery_pct is None
    assert event.engine_temp_c == pytest.approx(vehicle.motor_temp_c + 45, abs=0.1)


def test_ironhide_csv_with_local_time():
    vehicle, event = check("ironhide", IronhideVehicle)
    assert "+0530" in drive(IronhideVehicle)[1]
    assert event.fuel_pct == pytest.approx(vehicle.battery_pct, abs=0.1)


@pytest.mark.parametrize(
    "line",
    [b"IRH-001,1", b"a,b,c,d,e,f,g,h,i,j,k", b'IRH-001,"unterminated'],
    ids=["too-few-columns", "bad-values", "broken-quote"],
)
def test_bad_csv_lines_raise(line):
    with pytest.raises(Exception):
        ADAPTERS["ironhide"](line, START)


def test_empty_csv_cells_are_null_readings():
    cells = drive(IronhideVehicle)[1].split(",")
    cells[5] = cells[8] = ""
    event = ADAPTERS["ironhide"](",".join(cells).encode(), START)
    assert event.speed_kmh is None and event.fuel_pct is None


@pytest.mark.parametrize("vehicle_class", [KestrelVehicle, IronhideVehicle])
def test_brands_do_not_drive_identically(vehicle_class):
    assert vehicle_class(1, 1).position() != Vehicle(1, 1).position()
    lines = list(simulate(2, 3, 5, 1, START, vehicle_class))
    assert len(lines) == 6 and lines == list(simulate(2, 3, 5, 1, START, vehicle_class))
