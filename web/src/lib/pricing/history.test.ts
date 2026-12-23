import { describe, expect, it } from "vitest";

import { History, bps, sample } from "./history";

describe("History", () => {
  it("keeps the last value per second, skips older points, trims in chunks", () => {
    const h = new History(3);
    h.record(10, { a: 1 });
    h.record(10, { a: 2 });
    h.record(9, { a: 9 });
    h.record(11, { a: 3, b: undefined });
    expect(h.get("a")).toEqual({ t: [10, 11], v: [2, 3] });
    expect(h.get("b")).toBeUndefined();
    for (let s = 12; s < 80; s++) h.record(s, { a: s });
    expect(h.get("a")!.t.length).toBeLessThanOrEqual(3 + 60);
    expect(h.get("a")!.t.at(-1)).toBe(79);
  });

  it("lists keys by prefix", () => {
    const h = new History();
    h.record(1, { "dev:x": 1, "dev:y": 2, index: 3 });
    expect(h.keys("dev:")).toEqual(["x", "y"]);
  });
});

describe("sample", () => {
  it("takes mark basis in bps of the index and book spreads", () => {
    const mark = sample({
      type: "mark",
      name: "BTCUSDT-PERP",
      quote: "USDT",
      at: 0,
      mark: "100",
      index: "200",
      contract_mid: null,
      last_trade: "99",
      basis: "-2",
    });
    expect(mark).toMatchObject({ mark: 100, index: 200, last_trade: 99, contract_mid: undefined, basis_bps: -100 });
    expect(bps(101, 100)).toBeCloseTo(100);
    expect(bps(1, undefined)).toBeUndefined();
  });
});
