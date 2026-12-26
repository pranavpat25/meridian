import { useEffect, useState } from "react";

export async function get(path) {
  const response = await fetch(path);
  if (!response.ok) throw new Error(`${path}: ${response.status}`);
  return response.json();
}

// Changes to the server. The header proves the request comes from this page;
// see meridian/api.py.
export async function send(method, path, data) {
  const headers = { "X-Meridian": "1" };
  if (data) headers["Content-Type"] = "application/json";
  const response = await fetch(path, {
    method,
    headers,
    body: data && JSON.stringify(data),
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    const detail = typeof body.detail === "string" ? body.detail : null;
    throw new Error(detail || `request failed (${response.status})`);
  }
  return body;
}

export const post = (path, data) => send("POST", path, data);

// Fetch a path now and every few seconds. Returns [data, reload].
export function usePolled(path, seconds = 3) {
  const [data, setData] = useState(null);
  const [tick, setTick] = useState(0);
  useEffect(() => {
    let current = true;
    const load = () =>
      get(path)
        .then((value) => current && setData(value))
        .catch(() => {}); // keep the last good data while the API is away
    load();
    const timer = setInterval(load, seconds * 1000);
    return () => {
      current = false;
      clearInterval(timer);
    };
  }, [path, seconds, tick]);
  return [data, () => setTick((n) => n + 1)];
}
