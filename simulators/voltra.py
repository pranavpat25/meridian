"""Simulator for Voltra, a fictional EV maker: nested JSON, metric, ISO times.

Run from the repo root:
    .venv/bin/python -m simulators.voltra --vehicles 3 --ticks 10 --seed 1

Prints one JSON payload per line. The same --seed and --start give the same output.
"""

import argparse
import json
import math
import random
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone

# Loops of (lat, lon) waypoints in Bengaluru, joined by straight lines (not roads).
ROUTES = [
    [(12.9757, 77.6063), (12.9719, 77.6412), (12.9352, 77.6245), (12.9507, 77.5848)],
    [(12.9767, 77.5713), (13.0035, 77.5700), (12.9982, 77.5929), (12.9791, 77.5913)],
    [(12.9308, 77.5838), (12.9250, 77.5938), (12.9063, 77.5857), (12.9166, 77.5731)],
]
MAX_SPEED_KMH = 60.0
BATTERY_PCT_PER_KM = 0.25
AMBIENT_TEMP_C = 28.0


def distance_km(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Great-circle distance between two (lat, lon) points (haversine formula)."""
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    h = (
        math.sin((lat2 - lat1) / 2) ** 2
        + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371.0 * math.asin(math.sqrt(h))


def bearing_deg(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Compass direction from a to b: 0 is north, 90 is east."""
    lat1, lon1, lat2, lon2 = map(math.radians, (*a, *b))
    x = math.sin(lon2 - lon1) * math.cos(lat2)
    y = math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(
        lon2 - lon1
    )
    return math.degrees(math.atan2(x, y)) % 360


class Vehicle:
    """Movement shared by all brands; subclasses change only the payload."""

    prefix = "VLT"
    salt = ""  # keeps brands from driving identically with the same seed

    def __init__(self, number: int, seed: int):
        # Its own generator, so adding a vehicle does not change the others.
        self.random = random.Random(f"{self.salt}{seed}-{number}")
        self.id = f"{self.prefix}-{number:03d}"
        self.route = ROUTES[(number - 1) % len(ROUTES)]
        self.leg = 0  # index of the waypoint last passed
        self.leg_km = 0.0  # distance driven since that waypoint
        self.speed_kmh = 0.0
        self.odometer_km = self.random.uniform(1_000, 40_000)
        self.battery_pct = self.random.uniform(50, 95)
        self.motor_temp_c = AMBIENT_TEMP_C
        # Start somewhere along the loop, so vehicles on one route are apart.
        loop_km = sum(distance_km(*self._leg_ends(i)) for i in range(len(self.route)))
        self._advance(self.random.uniform(0, loop_km))

    def _leg_ends(self, leg: int):
        return self.route[leg], self.route[(leg + 1) % len(self.route)]

    def _advance(self, km: float) -> None:
        """Move along the loop, carrying any remainder past each waypoint."""
        self.leg_km += km
        while self.leg_km >= (length := distance_km(*self._leg_ends(self.leg))):
            self.leg_km -= length
            self.leg = (self.leg + 1) % len(self.route)

    def position(self) -> tuple[float, float]:
        start, end = self._leg_ends(self.leg)
        fraction = self.leg_km / distance_km(start, end)
        # Linear interpolation is accurate enough over a few kilometres.
        return tuple(s + (e - s) * fraction for s, e in zip(start, end))

    def drive(self, seconds: int) -> None:
        if self.battery_pct > 0:
            change = self.random.uniform(-8, 10)
            self.speed_kmh = min(MAX_SPEED_KMH, max(0.0, self.speed_kmh + change))
        else:
            self.speed_kmh = 0.0
        km = self.speed_kmh * seconds / 3600
        self._advance(km)
        self.odometer_km += km
        self.battery_pct = max(0.0, self.battery_pct - km * BATTERY_PCT_PER_KM)
        # The motor warms or cools towards a temperature that depends on speed.
        target = AMBIENT_TEMP_C + 0.4 * self.speed_kmh
        self.motor_temp_c += (target - self.motor_temp_c) * min(1.0, seconds / 120)

    def payload(self, seq: int, time: datetime) -> dict:
        lat, lon = self.position()
        return {
            "vehicle": {"id": self.id},
            "msg": {"seq": seq, "time": time.strftime("%Y-%m-%dT%H:%M:%SZ")},
            "position": {
                "latitude": round(lat, 6),
                "longitude": round(lon, 6),
                "headingDeg": round(bearing_deg(*self._leg_ends(self.leg)), 1),
            },
            "motion": {
                "speedKmh": round(self.speed_kmh, 1),
                "odometerKm": round(self.odometer_km, 3),
            },
            "ev": {
                "batteryPct": round(self.battery_pct, 1),
                "motorTempC": round(self.motor_temp_c, 1),
            },
            "status": {"ignition": self.battery_pct > 0},
        }


def simulate(
    vehicles: int,
    ticks: int,
    interval: int,
    seed: int,
    start: datetime,
    vehicle_class: type[Vehicle] = Vehicle,
) -> Iterator:
    """Yield payloads tick by tick. At the first tick every vehicle is parked."""
    fleet = [vehicle_class(number, seed) for number in range(1, vehicles + 1)]
    start = start.astimezone(timezone.utc)
    for tick in range(ticks):
        time = start + timedelta(seconds=tick * interval)
        for vehicle in fleet:
            if tick:
                vehicle.drive(interval)
            yield vehicle.payload(tick + 1, time)


def encode(payload: dict | str) -> str:
    """One payload as one line of text."""
    return payload if isinstance(payload, str) else json.dumps(payload)


def positive(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def timestamp(text: str) -> datetime:
    value = datetime.fromisoformat(text)
    if value.tzinfo is None:
        raise argparse.ArgumentTypeError("needs a timezone, for example a final Z")
    return value


def run_cli(vehicle_class: type[Vehicle], argv: list[str] | None) -> None:
    brand = vehicle_class.prefix
    parser = argparse.ArgumentParser(description=f"Print {brand} telemetry.")
    parser.add_argument("--vehicles", type=positive, default=3)
    parser.add_argument("--ticks", type=positive, default=10)
    parser.add_argument("--interval", type=positive, default=5, help="seconds")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--start", type=timestamp, help="default: now")
    args = parser.parse_args(argv)
    start = args.start or datetime.now(timezone.utc)
    for payload in simulate(
        args.vehicles, args.ticks, args.interval, args.seed, start, vehicle_class
    ):
        print(encode(payload))


def main(argv: list[str] | None = None) -> None:
    run_cli(Vehicle, argv)


if __name__ == "__main__":
    main()
