import L from "leaflet";
import "leaflet/dist/leaflet.css";
import { useEffect, useRef } from "react";
import { keyOf, OEM_COLORS } from "./live.js";

const CENTER = [12.965, 77.6]; // Bengaluru, where the simulators drive
const FLAG_MS = 2 * 60 * 1000;

export function isFlagged(vehicle, now = Date.now()) {
  return Boolean(vehicle.alert_at) && now - Date.parse(vehicle.alert_at) < FLAG_MS;
}

export function markerStyle(vehicle, selected, now = Date.now()) {
  const flagged = isFlagged(vehicle, now);
  return {
    radius: selected ? 10 : 7,
    color: flagged ? "#d00" : "#fff",
    weight: flagged ? 4 : 2,
    fillColor: vehicle.stale ? "#999" : OEM_COLORS[vehicle.oem] || "#555",
    fillOpacity: 1,
  };
}

export default function MapView({ vehicles, selected, onSelect, zones, onMapClick }) {
  const element = useRef(null);
  const map = useRef(null);
  const markers = useRef(new Map());
  const zoneLayer = useRef(null);
  const click = useRef(onMapClick);
  click.current = onMapClick;

  useEffect(() => {
    map.current = L.map(element.current).setView(CENTER, 13);
    L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
      maxZoom: 19,
      attribution: "&copy; OpenStreetMap contributors",
    }).addTo(map.current);
    zoneLayer.current = L.layerGroup().addTo(map.current);
    map.current.on("click", (e) => click.current?.(e.latlng));
    const drawn = markers.current;
    return () => {
      map.current.remove();
      drawn.clear();
    };
  }, []);

  useEffect(() => {
    zoneLayer.current.clearLayers();
    for (const zone of zones || []) {
      L.geoJSON(zone.area, { interactive: false, style: { color: "#444", weight: 1 } })
        .addTo(zoneLayer.current);
    }
  }, [zones]);

  useEffect(() => {
    for (const vehicle of vehicles.values()) {
      if (vehicle.lat === null) continue;
      const key = keyOf(vehicle);
      let marker = markers.current.get(key);
      if (!marker) {
        marker = L.circleMarker([vehicle.lat, vehicle.lon], {
          bubblingMouseEvents: false,
        }).addTo(map.current);
        marker.on("click", () => onSelect(key));
        markers.current.set(key, marker);
      }
      marker.setLatLng([vehicle.lat, vehicle.lon]);
      marker.setStyle(markerStyle(vehicle, key === selected));
      marker.setRadius(markerStyle(vehicle, key === selected).radius);
      // Vehicle IDs come from payloads: pass text nodes, never HTML.
      marker.bindTooltip(document.createTextNode(vehicle.vehicle_id));
    }
  }, [vehicles, selected, onSelect]);

  return <div ref={element} className="map" />;
}
