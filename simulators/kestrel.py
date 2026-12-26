"""Simulator for Kestrel: flat JSON, imperial units, epoch milliseconds.

Run: .venv/bin/python -m simulators.kestrel --vehicles 3 --ticks 10
"""

from datetime import datetime

from simulators.voltra import Vehicle, bearing_deg, run_cli

TANK_GALLONS = 15.0
KM_PER_MILE = 1.609344


class KestrelVehicle(Vehicle):
    prefix = "KST"
    salt = "kestrel-"

    def payload(self, seq: int, time: datetime) -> dict:
        lat, lon = self.position()
        return {
            "unit_id": self.id,
            "sq": seq,
            "t_ms": int(time.timestamp() * 1000),
            "lat": round(lat, 6),
            "lng": round(lon, 6),
            "spd_mph": round(self.speed_kmh / KM_PER_MILE, 2),
            "hdg": round(bearing_deg(*self._leg_ends(self.leg)), 1),
            "odo_mi": round(self.odometer_km / KM_PER_MILE, 3),
            # The shared "energy left" percentage is fuel for this brand.
            "fuel_gal": round(self.battery_pct / 100 * TANK_GALLONS, 3),
            "tank_gal": TANK_GALLONS,
            "coolant_f": round((self.motor_temp_c + 45) * 9 / 5 + 32, 1),
            "ign": int(self.battery_pct > 0),
        }


if __name__ == "__main__":
    run_cli(KestrelVehicle, None)
