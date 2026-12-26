import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { AlertList, GeofenceForm } from "./Sidebar.jsx";

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("AlertList", () => {
  it("selects the vehicle of a clicked alert", () => {
    const onSelect = vi.fn();
    const alert = { id: 1, oem: "dune", vehicle_id: "D1", detail: "left Depot", ts: 0 };
    render(<AlertList alerts={[alert]} onSelect={onSelect} />);
    fireEvent.click(screen.getByText("left Depot", { exact: false }));
    expect(onSelect).toHaveBeenCalledWith("dune/D1");
  });
});

describe("GeofenceForm", () => {
  it("needs a clicked centre, then posts the zone", () => {
    const fetch = vi.fn().mockResolvedValue({ ok: true, json: async () => ({}) });
    vi.stubGlobal("fetch", fetch);
    const { rerender } = render(<GeofenceForm zones={[]} at={null} reload={() => {}} />);
    fireEvent.change(screen.getByPlaceholderText("Zone name"), { target: { value: "Depot" } });
    expect(screen.getByText("Add zone").disabled).toBe(true);

    rerender(<GeofenceForm zones={[]} at={{ lat: 1, lng: 2 }} reload={() => {}} />);
    fireEvent.click(screen.getByText("Add zone"));
    expect(JSON.parse(fetch.mock.calls[0][1].body)).toEqual({
      name: "Depot", lat: 1, lon: 2, radius_m: 500,
    });
  });
});
