import { useEffect, useState } from "react";

export const OEM_COLORS = {
  voltra: "#1f77b4",
  kestrel: "#ff7f0e",
  ironhide: "#2ca02c",
  zephyr: "#9467bd",
  dune: "#8c564b",
};

export const keyOf = (v) => `${v.oem}/${v.vehicle_id}`;

// Vehicles by key, updated with a message from the feed.
export function merge(vehicles, message) {
  const next = new Map(vehicles);
  for (const vehicle of message.vehicles) next.set(keyOf(vehicle), vehicle);
  return next;
}

// The live feed, reconnecting whenever it drops.
export function useVehicles() {
  const [vehicles, setVehicles] = useState(new Map());
  const [connected, setConnected] = useState(false);
  useEffect(() => {
    let socket;
    let timer;
    let stopped = false;
    function open() {
      const scheme = window.location.protocol === "https:" ? "wss" : "ws";
      socket = new WebSocket(`${scheme}://${window.location.host}/ws/vehicles`);
      socket.onopen = () => setConnected(true);
      socket.onmessage = (e) => setVehicles((v) => merge(v, JSON.parse(e.data)));
      socket.onclose = () => {
        setConnected(false);
        if (!stopped) timer = setTimeout(open, 2000);
      };
    }
    open();
    return () => {
      stopped = true;
      clearTimeout(timer);
      socket.close();
    };
  }, []);
  return [vehicles, connected];
}
