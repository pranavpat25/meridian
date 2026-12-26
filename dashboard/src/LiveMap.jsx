import { useState } from "react";
import { usePolled } from "./api.js";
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

export function TripList({ trips }) {
  if (!trips) return null;
  if (trips.length === 0) return <p>No trips in the last 24 hours.</p>;
  return (
    <table>
      <thead>
        <tr><th>Started</th><th>Minutes</th><th>km</th></tr>
      </thead>
      <tbody>
        {trips.map((trip) => (
          <tr key={trip.start}>
            <td>{new Date(trip.start).toLocaleTimeString()}</td>
            <td>{(trip.duration_seconds / 60).toFixed(1)}</td>
            <td>{trip.distance_km.toFixed(2)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function Trips({ vehicle }) {
  const query = new URLSearchParams({ oem: vehicle.oem, vehicle_id: vehicle.vehicle_id });
  const [trips] = usePolled(`/api/trips?${query}`, 10);
  return <TripList trips={trips} />;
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
        {vehicles.has(selected) && <Trips key={selected} vehicle={vehicles.get(selected)} />}
      </aside>
    </div>
  );
}
