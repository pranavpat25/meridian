"""Two brands with no mapping, to exercise quarantine and the mapping agent.

zephyr: nested JSON, mph and Fahrenheit, epoch seconds, unfamiliar names.
dune: CSV with no header, metric, epoch seconds.
"""

from datetime import datetime

from simulators.voltra import Vehicle, bearing_deg


class ZephyrVehicle(Vehicle):
    prefix = "ZPH"
    salt = "zephyr-"

    def payload(self, seq: int, time: datetime) -> dict:
        lat, lon = self.position()
        return {
            "device": {"serial": self.id},
            "counter": seq,
            "recordedAt": int(time.timestamp()),
            "gps": {
                "latDeg": round(lat, 6),
                "lonDeg": round(lon, 6),
                "courseDeg": round(bearing_deg(*self._leg_ends(self.leg)), 1),
            },
            "velocity_mph": round(self.speed_kmh / 1.609344, 2),
            "mileage": round(self.odometer_km / 1.609344, 3),
            "socPercent": round(self.battery_pct, 1),
            "thermal": {"motor_f": round(self.motor_temp_c * 9 / 5 + 32, 1)},
            "powerOn": self.battery_pct > 0,
        }


class DuneVehicle(Vehicle):
    prefix = "DUN"
    salt = "dune-"

    def payload(self, seq: int, time: datetime) -> str:
        lat, lon = self.position()
        values = [
            int(time.timestamp()),
            self.id,
            seq,
            round(lat, 6),
            round(lon, 6),
            round(self.speed_kmh, 1),
            round(bearing_deg(*self._leg_ends(self.leg)), 1),
            round(self.odometer_km, 3),
            round(self.battery_pct, 1),
            round(self.motor_temp_c + 45, 1),
            int(self.battery_pct > 0),
        ]
        return ",".join(map(str, values))


MYSTERY = {"zephyr": ZephyrVehicle, "dune": DuneVehicle}
