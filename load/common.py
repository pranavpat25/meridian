"""Events for load tests."""

import json
from datetime import datetime

from simulators.voltra import Vehicle


def event(vehicle: Vehicle, vehicle_id: str, seq: int, ts: datetime) -> str:
    data = vehicle.payload(seq, ts)
    data["vehicle"]["id"] = vehicle_id
    data["msg"]["time"] = ts.isoformat()  # sub-second, so no two share a time
    return json.dumps(data)
