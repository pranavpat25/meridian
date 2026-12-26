"""Each user posts one batch of 100 events a second, so rate = users x 100."""

import itertools
import os
from datetime import datetime, timedelta, timezone

from locust import FastHttpUser, constant_throughput, task

from load.common import event
from simulators.voltra import Vehicle

VEHICLES_PER_USER = 10
EVENTS_PER_VEHICLE = 10
users = itertools.count()


class Fleet(FastHttpUser):
    wait_time = constant_throughput(1)

    def on_start(self):
        number = next(users)
        self.vehicles = [
            (f"load-{os.environ['LOAD_RUN']}-{number}-{n}", Vehicle(n + 1, number))
            for n in range(VEHICLES_PER_USER)
        ]
        self.seq = itertools.count()

    @task
    def send_batch(self):
        now = datetime.now(timezone.utc)
        lines = []
        for step in range(EVENTS_PER_VEHICLE):
            ts = now - timedelta(seconds=(EVENTS_PER_VEHICLE - 1 - step) / 10)
            for vehicle_id, vehicle in self.vehicles:
                vehicle.drive(0.1)
                lines.append(event(vehicle, vehicle_id, next(self.seq), ts))
        self.client.post("/v1/ingest/voltra", data="\n".join(lines))
