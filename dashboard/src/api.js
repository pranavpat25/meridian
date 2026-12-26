import { useEffect, useState } from "react";

export async function get(path) {
  const response = await fetch(path);
  if (!response.ok) throw new Error(`${path}: ${response.status}`);
  return response.json();
}

export async function post(path) {
  // The header proves the request comes from this page; see meridian/api.py.
  const response = await fetch(path, { method: "POST", headers: { "X-Meridian": "1" } });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.detail || `${response.status}`);
  return body;
}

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
