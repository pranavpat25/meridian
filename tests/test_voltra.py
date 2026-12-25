import json
from datetime import datetime, timezone

import pytest

from simulators.voltra import distance_km, main, simulate

START = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def run(vehicles=3, ticks=200, interval=5, seed=1):
    return list(simulate(vehicles, ticks, interval, seed, START))


def of_vehicle(payloads, vehicle_id):
    return [p for p in payloads if p["vehicle"]["id"] == vehicle_id]


def test_same_seed_gives_same_output():
    assert run() == run()
    assert run(seed=1) != run(seed=2)


def test_adding_a_vehicle_leaves_the_others_unchanged():
    assert of_vehicle(run(vehicles=3), "VLT-001") == of_vehicle(
        run(vehicles=4), "VLT-001"
    )


def test_sequence_and_time_increase():
    payloads = of_vehicle(run(ticks=3), "VLT-002")
    assert [p["msg"]["seq"] for p in payloads] == [1, 2, 3]
    assert [p["msg"]["time"] for p in payloads] == [
        "2026-01-01T12:00:00Z",
        "2026-01-01T12:00:05Z",
        "2026-01-01T12:00:10Z",
    ]


@pytest.mark.parametrize("vehicle_id", ["VLT-001", "VLT-002", "VLT-003"])
def test_movement_matches_speed_and_odometer(vehicle_id):
    payloads = of_vehicle(run(), vehicle_id)
    driven = moved = 0.0
    for before, after in zip(payloads, payloads[1:]):
        km = after["motion"]["odometerKm"] - before["motion"]["odometerKm"]
        assert km == pytest.approx(after["motion"]["speedKmh"] * 5 / 3600, abs=0.002)
        points = [
            (p["position"]["latitude"], p["position"]["longitude"])
            for p in (before, after)
        ]
        # A straight line is never longer than the path (it cuts corners).
        assert distance_km(*points) <= km + 0.002
        driven += km
        moved += distance_km(*points)
    assert driven > 1
    assert moved == pytest.approx(driven, rel=0.05)


def test_values_stay_in_range_and_battery_only_drains():
    # Long enough (10 hours) to empty the battery and pass many waypoints.
    payloads = of_vehicle(run(vehicles=1, ticks=600, interval=60), "VLT-001")
    battery = [p["ev"]["batteryPct"] for p in payloads]
    assert battery == sorted(battery, reverse=True)
    assert battery[-1] == 0
    assert payloads[-1]["motion"]["speedKmh"] == 0
    assert payloads[-1]["status"]["ignition"] is False
    for p in payloads:
        assert 12.8 < p["position"]["latitude"] < 13.1
        assert 77.5 < p["position"]["longitude"] < 77.7
        assert 0 <= p["position"]["headingDeg"] <= 360
        assert 0 <= p["motion"]["speedKmh"] <= 60


def test_command_prints_one_json_object_per_line(capsys):
    main(["--vehicles", "2", "--ticks", "3", "--start", "2026-01-01T17:30:00+05:30"])
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 6
    assert json.loads(lines[0])["msg"]["time"] == "2026-01-01T12:00:00Z"


@pytest.mark.parametrize(
    "args", [["--vehicles", "0"], ["--start", "2026-01-01T12:00:00"]]
)
def test_command_rejects_bad_arguments(args):
    with pytest.raises(SystemExit):
        main(args)
