"""Simulator for Ironhide: CSV lines, short names, local time with an offset.

Run: .venv/bin/python -m simulators.ironhide --vehicles 3 --ticks 10

Columns: vid,sn,dt,la,lo,spd,hd,odo,fl,et,ig
"""

from datetime import datetime, timedelta, timezone

from simulators.voltra import Vehicle, bearing_deg, run_cli

LOCAL_TIME = timezone(timedelta(hours=5, minutes=30))


class IronhideVehicle(Vehicle):
    prefix = "IRH"
    salt = "ironhide-"

    def payload(self, seq: int, time: datetime) -> str:
        lat, lon = self.position()
        values = [
            self.id,
            seq,
            time.astimezone(LOCAL_TIME).strftime("%d/%m/%Y %H:%M:%S %z"),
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


if __name__ == "__main__":
    run_cli(IronhideVehicle, None)
