"""Drive every brand in real time and post the payloads to the ingest API.

Run: .venv/bin/python -m simulators.fleet --duration 60 --faults 0.02 --mystery
"""

import argparse
import itertools
import os
import random
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

from simulators.ironhide import IronhideVehicle
from simulators.kestrel import KestrelVehicle
from simulators.mystery import MYSTERY
from simulators.voltra import Vehicle, encode

BRANDS = {"voltra": Vehicle, "kestrel": KestrelVehicle, "ironhide": IronhideVehicle}
MAX_BATCH = 500


def inject(lines: list[str], held: list[str], rng: random.Random, rate: float) -> list:
    """Duplicate, delay or corrupt payloads. Delayed ones come back next tick."""
    out, delayed = [], []
    for line in lines:
        if rng.random() >= rate:
            out.append(line)
            continue
        fault = rng.choice(["duplicate", "late", "corrupt"])
        if fault == "duplicate":
            out += [line, line]
        elif fault == "late":
            delayed.append(line)
        else:
            out += [line, line[: len(line) // 2]]  # the good one and a torn copy
    out += held
    held[:] = delayed
    return out


def glitch(vehicle: Vehicle, rng: random.Random) -> None:
    """A physically odd change, for the anomaly rules to catch."""
    kind = rng.choice(["teleport", "speed", "fuel"])
    if kind == "teleport":
        vehicle._advance(3.0)
    elif kind == "speed":
        vehicle.speed_kmh = 190.0
    else:
        vehicle.battery_pct = max(0.0, vehicle.battery_pct - 25)


def post(url: str, lines: list[str], attempts: int = 30, sleep=time.sleep) -> None:
    """Retry until accepted: the API promises nothing without a 202."""
    body = "\n".join(lines).encode()
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(url, data=body, timeout=20):
                return
        except urllib.error.HTTPError as error:
            if error.code < 500 or attempt == attempts:
                raise
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            if attempt == attempts:
                raise
        sleep(min(5, attempt * 0.5))


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    default_url = os.environ.get("INGEST_URL", "http://127.0.0.1:8000")
    parser.add_argument("--url", default=default_url)
    parser.add_argument("--vehicles", type=int, default=5, help="per brand")
    parser.add_argument("--interval", type=int, default=2, help="seconds per tick")
    parser.add_argument("--duration", type=int, default=0, help="0 runs forever")
    parser.add_argument("--faults", type=float, default=0.0, help="share 0..1")
    parser.add_argument("--mystery", action="store_true", help="add unknown formats")
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args(argv)

    brands = {**BRANDS, **(MYSTERY if args.mystery else {})}
    rng = random.Random(args.seed)
    fleets = {
        oem: [cls(n, args.seed) for n in range(1, args.vehicles + 1)]
        for oem, cls in brands.items()
    }
    held = {oem: [] for oem in fleets}
    started = time.monotonic()
    for tick in itertools.count(1):
        now = datetime.now(timezone.utc)
        for oem, fleet in fleets.items():
            lines = []
            for vehicle in fleet:
                vehicle.drive(args.interval)
                if rng.random() < args.faults / 2:
                    glitch(vehicle, rng)
                # Time-based sequence numbers stay unique across restarts.
                lines.append(encode(vehicle.payload(int(now.timestamp()), now)))
            lines = inject(lines, held[oem], rng, args.faults)
            for start in range(0, len(lines), MAX_BATCH):
                post(f"{args.url}/v1/ingest/{oem}", lines[start : start + MAX_BATCH])
        if args.duration and time.monotonic() - started >= args.duration:
            print(f"sent {tick} ticks for {', '.join(fleets)}")
            return
        time.sleep(max(0.0, tick * args.interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
