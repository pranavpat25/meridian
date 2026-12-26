import { useState } from "react";
import { post, send, usePolled } from "./api.js";

export function AlertList({ alerts, onSelect }) {
  if (!alerts) return null;
  if (alerts.length === 0) return <p>No alerts.</p>;
  return (
    <ul className="alerts">
      {alerts.map((alert) => (
        <li key={alert.id} onClick={() => onSelect(`${alert.oem}/${alert.vehicle_id}`)}>
          <strong>{alert.vehicle_id}</strong> {alert.detail}
          <small> {new Date(alert.ts).toLocaleTimeString()}</small>
        </li>
      ))}
    </ul>
  );
}

// Zones are circles: name it, set a radius, then click the map.
export function GeofenceForm({ zones, at, reload }) {
  const [name, setName] = useState("");
  const [radius, setRadius] = useState(500);
  const [error, setError] = useState("");

  async function change(action) {
    try {
      await action();
      setError("");
    } catch (e) {
      setError(e.message);
    }
    reload();
  }

  function add(event) {
    event.preventDefault();
    change(async () => {
      await post("/api/geofences", { name, lat: at.lat, lon: at.lng, radius_m: Number(radius) });
      setName("");
    });
  }

  return (
    <>
      <form onSubmit={add}>
        <input value={name} onChange={(e) => setName(e.target.value)} placeholder="Zone name" />
        <input type="number" value={radius} onChange={(e) => setRadius(e.target.value)} />
        <button disabled={!name || !at}>Add zone</button>
      </form>
      <p>{at ? `Centre: ${at.lat.toFixed(4)}, ${at.lng.toFixed(4)}` : "Click the map for a centre."}</p>
      {error && <p className="bad">{error}</p>}
      <ul>
        {zones?.map((zone) => (
          <li key={zone.id}>
            {zone.name}{" "}
            <button onClick={() => change(() => send("DELETE", `/api/geofences/${zone.id}`))}>
              Delete
            </button>
          </li>
        ))}
      </ul>
    </>
  );
}

export function Alerts({ onSelect }) {
  const [alerts] = usePolled("/api/alerts?limit=30", 2);
  return <AlertList alerts={alerts} onSelect={onSelect} />;
}
