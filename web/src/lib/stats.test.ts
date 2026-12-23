import { describe, expect, it } from "vitest";

import { rates, statsUrl } from "./stats";

describe("stats", () => {
  it("derives the stats URL from the WebSocket URL", () => {
    expect(statsUrl("wss://pricing.example.com/ws", 50061)).toBe("https://pricing.example.com/stats");
    expect(statsUrl("ws://10.0.0.2:50051/ws", 50051)).toBe("http://10.0.0.2:50051/stats");
    expect(statsUrl(undefined, 50061)).toBe("http://127.0.0.1:50061/stats");
  });

  it("turns two readings into per-second rates, skipping restarts", () => {
    const r = rates(
      { now: 1000, items: [{ k: "a", n: 10 }, { k: "b", n: 50 }] },
      { now: 3000, items: [{ k: "a", n: 30 }, { k: "b", n: 5 }, { k: "c", n: 1 }] },
      (i) => i.k,
      (i) => i.n,
    );
    expect(Object.fromEntries(r)).toEqual({ a: 10 });
  });
});
