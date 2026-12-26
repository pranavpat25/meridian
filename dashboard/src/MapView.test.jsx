import { describe, expect, it } from "vitest";
import { isFlagged, markerStyle } from "./MapView.jsx";

const now = Date.parse("2026-01-01T12:05:00Z");

describe("markers", () => {
  it("are flagged for two minutes after an alert", () => {
    expect(isFlagged({ alert_at: "2026-01-01T12:04:00Z" }, now)).toBe(true);
    expect(isFlagged({ alert_at: "2026-01-01T12:00:00Z" }, now)).toBe(false);
    expect(isFlagged({ alert_at: null }, now)).toBe(false);
  });

  it("turn grey when stale", () => {
    expect(markerStyle({ oem: "voltra", stale: true }, false, now).fillColor).toBe("#999");
  });
});
