import { describe, expect, it } from "vitest";

import type { BookLevel } from "@/lib/marketdata/book";

import { CURVE_SIZES, cumulativeDepth, impactCurve, sweep, usdtPer, venueCost } from "./execution";

const lv = (rows: [number, number][]): BookLevel[] => {
  let cumulative = 0;
  return rows.map(([p, q]) => {
    cumulative += q;
    return { price: String(p), quantity: String(q), p, q, cumulative };
  });
};

describe("sweep", () => {
  it("averages what a notional takes, and says when the book runs out", () => {
    const asks = lv([
      [100, 1],
      [101, 1],
    ]);
    // 150: all of 100, then 50 worth at 101.
    const f = sweep(asks, 150)!;
    expect(f.quantity).toBeCloseTo(1 + 50 / 101);
    expect(f.average).toBeCloseTo(150 / f.quantity);
    expect(f).toMatchObject({ worst: 101, levels: 2, complete: true });
    expect(sweep(asks, 1000)).toMatchObject({ complete: false, quantity: 2 });
    expect(sweep([], 10)).toBeUndefined();
  });
});

describe("venueCost", () => {
  const book = { bids: lv([[99, 10]]), asks: lv([[101, 10]]), rate: 1, fee: 0.001 };

  it("splits the cost of a buy into venue, half spread, impact and fee", () => {
    const c = venueCost(book, "buy", 100, 100, 1)!;
    expect(c.venueBps).toBeCloseTo(0);
    expect(c.spreadBps).toBeCloseTo(100);
    expect(c.impactBps).toBeCloseTo(0);
    expect(c.feeBps).toBeCloseTo(10);
    expect(c.price).toBeCloseTo(101 * 1.001);
    expect(c.totalBps).toBeCloseTo((101 * 1.001 / 100 - 1) * 10_000);
  });

  it("counts a sell's cost as how far below the index it fills, and converts quotes", () => {
    // A USDC book at 1.001 USDT per USDC, index 100 USDT.
    const usdc = { ...book, rate: 1.001 };
    const c = venueCost(usdc, "sell", 100, 100, 1.001, false)!;
    expect(c.price).toBeCloseTo(99 * 1.001);
    expect(c.totalBps).toBeCloseTo((1 - 99.099 / 100) * 10_000);
    expect(c.feeBps).toBeCloseTo(0);
    // A venue whose mid sits above the index is cheaper to sell at.
    expect(c.venueBps).toBeLessThan(0);
  });

  it("draws the curve until the book runs out", () => {
    const thin = { bids: lv([[99, 1]]), asks: lv([[101, 30]]), rate: 1, fee: 0 };
    const curve = impactCurve(thin, "buy", 100, 1);
    expect(curve).toHaveLength(CURVE_SIZES.length);
    // 30 × 101 = 3,030 USD deep: 1k and 2k fill, 5k does not.
    expect(curve.slice(0, 2).every((c) => c !== undefined)).toBe(true);
    expect(curve.slice(2).every((c) => c === undefined)).toBe(true);
  });
});

describe("helpers", () => {
  it("converts quotes to USDT by the USDC rate", () => {
    expect(usdtPer("USDT", 1.001)).toBe(1);
    expect(usdtPer("USD", 1.001)).toBe(1.001);
    expect(usdtPer("TWD", 1.001)).toBeUndefined();
  });

  it("accumulates depth outwards from the index", () => {
    const book = { bids: lv([[99.5, 1], [99, 2]]), asks: lv([[100.2, 1]]), rate: 1 };
    const d = cumulativeDepth(book, 100, 0.01, 2, 1);
    // Steps of 0.5: bids in (99.5, 100] → 99.5, then down to 99.
    expect(d.bids[0]).toBeCloseTo(0);
    expect(d.bids[1]).toBeCloseTo(99.5);
    expect(d.asks[0]).toBeCloseTo(100.2);
    expect(d.asks[1]).toBeCloseTo(100.2);
  });
});
