import { cleanup, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import { merge } from "./live.js";
import { TripList, VehicleDetails } from "./LiveMap.jsx";

afterEach(cleanup);

const vehicle = (changes) => ({
  oem: "voltra", vehicle_id: "V1", ts: "2026-01-01T12:00:00Z",
  speed_kmh: 41.6, battery_pct: 80, fuel_pct: null, ...changes,
});

describe("merge", () => {
  it("replaces a vehicle and keeps the others", () => {
    const first = merge(new Map(), { vehicles: [vehicle(), vehicle({ oem: "dune" })] });
    const next = merge(first, { vehicles: [vehicle({ speed_kmh: 5 })] });
    expect(next.size).toBe(2);
    expect(next.get("voltra/V1").speed_kmh).toBe(5);
    expect(first.get("voltra/V1").speed_kmh).toBe(41.6);
  });
});

describe("VehicleDetails", () => {
  it("shows battery for an EV and fuel otherwise", () => {
    const { rerender } = render(<VehicleDetails vehicle={vehicle()} />);
    expect(screen.getByText(/battery 80%/)).toBeTruthy();
    rerender(<VehicleDetails vehicle={vehicle({ battery_pct: null, fuel_pct: 30 })} />);
    expect(screen.getByText(/fuel 30%/)).toBeTruthy();
  });
});

describe("TripList", () => {
  it("shows minutes and kilometres", () => {
    const trip = { start: "2026-01-01T12:00:00Z", duration_seconds: 90, distance_km: 1.234 };
    render(<TripList trips={[trip]} />);
    expect(screen.getByText("1.5")).toBeTruthy();
    expect(screen.getByText("1.23")).toBeTruthy();
  });

  it("says when there are none", () => {
    render(<TripList trips={[]} />);
    expect(screen.getByText(/No trips/)).toBeTruthy();
  });
});
