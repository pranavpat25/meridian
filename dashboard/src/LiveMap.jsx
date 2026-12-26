import { useState } from "react";
import { useVehicles } from "./live.js";
import MapView from "./MapView.jsx";

export function VehicleDetails({ vehicle }) {
  if (!vehicle) return <p>Select a vehicle on the map.</p>;
  const level = vehicle.battery_pct ?? vehicle.fuel_pct;
  return (
    <div className="card">
      <h3>{vehicle.vehicle_id}</h3>
      <p>
        {vehicle.oem} · {vehicle.speed_kmh?.toFixed(0) ?? "?"} km/h ·{" "}
        {vehicle.battery_pct == null ? "fuel" : "battery"} {level?.toFixed(0) ?? "?"}%
      </p>
      <p>Last report {new Date(vehicle.ts).toLocaleTimeString()}</p>
    </div>
  );
}

export default function LiveMap() {
  const [vehicles, connected] = useVehicles();
  const [selected, setSelected] = useState(null);
  return (
    <div className="split">
      <MapView vehicles={vehicles} selected={selected} onSelect={setSelected} />
      <aside>
        <p className={connected ? "good" : "bad"}>
          {connected ? "Live" : "Reconnecting…"}: {vehicles.size} vehicles
        </p>
        <VehicleDetails vehicle={vehicles.get(selected)} />
      </aside>
    </div>
  );
}
