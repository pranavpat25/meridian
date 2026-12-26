import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { post } from "./api.js";
import { Proposal } from "./Mappings.jsx";

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const proposal = (passed, status = "pending") => ({
  id: 3,
  oem: "zephyr",
  status,
  provider: "fake",
  spec: { fields: { speed_kmh: { path: "v", unit: "mph" } } },
  report: {
    passed,
    parsed: 9,
    samples: 10,
    errors: {},
    example: null,
    checks: [{ name: "speed agrees with GPS", value: 1.6, ok: passed, meaning: "ratio" }],
  },
});

describe("Proposal", () => {
  it("lets a person approve a passing proposal", () => {
    const onDecide = vi.fn();
    render(<Proposal proposal={proposal(true)} onDecide={onDecide} />);
    fireEvent.click(screen.getByText("Approve"));
    expect(onDecide).toHaveBeenCalledWith(3, "approve");
  });

  it("blocks approval of a failing one but allows rejection", () => {
    const onDecide = vi.fn();
    render(<Proposal proposal={proposal(false)} onDecide={onDecide} />);
    expect(screen.getByText("Approve").disabled).toBe(true);
    fireEvent.click(screen.getByText("Reject"));
    expect(onDecide).toHaveBeenCalledWith(3, "reject");
  });

  it("offers no decision once decided", () => {
    render(<Proposal proposal={proposal(true, "approved")} onDecide={() => {}} />);
    expect(screen.queryByText("Approve")).toBeNull();
  });
});

describe("post", () => {
  it("sends the dashboard header and reports the server's reason", async () => {
    const fetch = vi.fn().mockResolvedValue({
      ok: false,
      status: 409,
      json: async () => ({ detail: "nothing is quarantined" }),
    });
    vi.stubGlobal("fetch", fetch);
    await expect(post("/api/x")).rejects.toThrow("nothing is quarantined");
    expect(fetch.mock.calls[0][1].headers["X-Meridian"]).toBe("1");
  });
});
