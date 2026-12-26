"""Raise the event rate step by step and measure what the pipeline does.

    scripts/isolated.sh docker compose up -d --build --wait
    scripts/isolated.sh .venv/bin/python -m load.run

Latency is from posting a probe event to receiving it on the dashboard's
WebSocket, measured on one clock. It does not include drawing it in a browser.
"""

import argparse
import csv
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from websockets.sync.client import connect as websocket

from load.common import event
from simulators.fleet import post
from simulators.voltra import Vehicle

OUT = Path(".tmp/load")
BATCH = 100
PROBE_VEHICLES = 100
PROBE_INTERVAL = 0.1
# A rate counts as sustained only if all of these hold.
MIN_ACHIEVED = 0.95  # of the target rate
MAX_DRAIN_SECONDS = 5
MAX_P99_MS = 2000


class Probe:
    """Posts one marker event at a time and waits for each on the feed."""

    def __init__(self, ingest: str, feed: str):
        self.ingest, self.feed = ingest, feed
        self.run = uuid.uuid4().hex[:8]
        self.pending: dict[str, tuple[datetime, float]] = {}
        self.latencies: list[float] = []
        self.sent = 0
        self.stop_sending = threading.Event()
        self.stop_reading = threading.Event()

    def start(self):
        self.connected = threading.Event()
        self.threads = [
            threading.Thread(target=self.read),
            threading.Thread(target=self.send),
        ]
        self.threads[0].start()
        assert self.connected.wait(10), "could not open the feed"
        self.threads[1].start()

    def read(self):
        with websocket(self.feed, max_size=None) as socket:
            self.connected.set()
            while not self.stop_reading.is_set():
                try:
                    message = socket.recv(timeout=0.5)
                except TimeoutError:
                    continue
                received = time.monotonic()
                for vehicle in json.loads(message)["vehicles"]:
                    waiting = self.pending.get(vehicle["vehicle_id"])
                    if waiting and datetime.fromisoformat(vehicle["ts"]) == waiting[0]:
                        self.latencies.append((received - waiting[1]) * 1000)
                        del self.pending[vehicle["vehicle_id"]]

    def send(self):
        fleet = [Vehicle(n + 1, 0) for n in range(PROBE_VEHICLES)]
        while not self.stop_sending.wait(PROBE_INTERVAL):
            vehicle_id = f"probe-{self.run}-{self.sent % PROBE_VEHICLES}"
            ts = datetime.now(timezone.utc)
            line = event(fleet[self.sent % PROBE_VEHICLES], vehicle_id, self.sent, ts)
            self.pending[vehicle_id] = (ts, time.monotonic())
            self.sent += 1
            post(f"{self.ingest}/v1/ingest/voltra", [line])

    def finish(self) -> list[float]:
        self.stop_sending.set()
        self.threads[1].join()
        deadline = time.monotonic() + 30
        while self.pending and time.monotonic() < deadline:
            time.sleep(0.2)
        self.stop_reading.set()
        self.threads[0].join()
        return self.latencies


def lag(group: str) -> int:
    output = subprocess.run(
        ["docker", "compose", "exec", "-T", "redpanda", "rpk", "group", "describe",
         group],
        check=True, capture_output=True, text=True,
    ).stdout
    [line] = [x for x in output.splitlines() if x.startswith("TOTAL-LAG")]
    return int(line.split()[1])


def stored(run: str) -> int:
    from meridian.db import connect

    with connect() as conn:
        return conn.execute(
            "SELECT count(*) FROM canonical_events WHERE vehicle_id LIKE %s",
            [f"load-{run}-%"],
        ).fetchone()[0]


def busiest() -> str:
    """CPU use of this stack's busiest containers right now."""
    ids = subprocess.run(
        ["docker", "compose", "ps", "-q"], check=True, capture_output=True, text=True
    ).stdout.split()
    lines = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.CPUPerc}} {{.Name}}", *ids],
        check=True, capture_output=True, text=True,
    ).stdout.splitlines()
    lines.sort(key=lambda x: float(x.split("%")[0]), reverse=True)
    return ", ".join(f"{name.split('-')[-2]} {cpu}" for cpu, name in map(str.split, lines[:4]))


def is_sustained(result: dict) -> bool:
    return (
        result["achieved"] >= MIN_ACHIEVED * result["target"]
        and not result["failures"]
        and result["stored"] == result["sent"]
        and result["drain_s"] <= MAX_DRAIN_SECONDS
        and result["p99_ms"] <= MAX_P99_MS
    )


def step(rate: int, seconds: int) -> dict:
    ingest = f"http://127.0.0.1:{os.environ['INGEST_PORT']}"
    run = uuid.uuid4().hex[:8]
    users = rate // BATCH
    probe = Probe(ingest, f"ws://127.0.0.1:{os.environ['API_PORT']}/ws/vehicles")
    probe.start()
    locust = subprocess.Popen(
        [sys.executable, "-m", "locust", "-f", "load/locustfile.py", "--headless",
         "-u", str(users), "-r", str(users), "-t", f"{seconds}s", "--stop-timeout",
         "10", "--host", ingest, "--csv", str(OUT / f"{rate}")],
        env={**os.environ, "LOAD_RUN": run},
        stdout=subprocess.DEVNULL,
        stderr=(OUT / f"{rate}.log").open("w"),
    )
    time.sleep(seconds / 2)
    cpu = busiest()
    locust.wait()
    stopped = time.monotonic()
    with (OUT / f"{rate}_stats.csv").open() as f:
        total = [row for row in csv.DictReader(f) if row["Name"] == "Aggregated"][0]
    requests, failures = int(total["Request Count"]), int(total["Failure Count"])
    sent = (requests - failures) * BATCH
    # Drained: every event is a row, and no worker is behind.
    count = stored(run)
    while time.monotonic() - stopped < 120 and (
        count < sent or any(lag(g) for g in ("normalizer", "writer", "analyzer"))
    ):
        time.sleep(0.5)
        count = stored(run)
    drain = time.monotonic() - stopped
    latencies = probe.finish()

    cuts = statistics.quantiles(latencies, n=100, method="inclusive")
    result = {
        "target": rate,
        "achieved": round(float(total["Requests/s"]) * BATCH),
        "sent": sent,
        "stored": count,
        "failures": failures,
        "drain_s": round(drain, 1),
        "p50_ms": round(cuts[49]),
        "p95_ms": round(cuts[94]),
        "p99_ms": round(cuts[98]),
        "probes": f"{len(latencies)}/{probe.sent}",
        "cpu": cpu,
    }
    result["sustained"] = is_sustained(result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rates", type=int, nargs="+",
                        default=[500, 1000, 2000, 4000, 8000, 12000, 16000])
    parser.add_argument("--seconds", type=int, default=60)
    args = parser.parse_args()
    from dotenv import load_dotenv

    load_dotenv()
    OUT.mkdir(parents=True, exist_ok=True)
    for rate in args.rates:
        result = step(rate, args.seconds)
        print(json.dumps(result), flush=True)
        if not result["sustained"]:
            break


if __name__ == "__main__":
    main()
