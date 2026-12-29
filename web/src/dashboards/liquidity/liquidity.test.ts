import { describe, expect, it } from "vitest";

import { OrderBook } from "@/lib/marketdata/book";
import type { Level, Trade } from "@/lib/marketdata/protocol";

import { LiquidityStore, LiquidityView, NOTHING, RANGES, rowPrices, sampleBook, scaled, SPANS, TICK_MS, UNKNOWN } from "./liquidity";

function book(bids: Level[], asks: Level[]): OrderBook {
  const b = new OrderBook();
  b.snapshot({ bids, asks, update_id: 1, event_time: 0 });
  return b;
}

/** Mid 10000, so 1 of price is 1 bp. */
const simple = () => book([["9999.9", "1"], ["9998.9", "2"], ["9980", "1"]], [["10000.1", "3"], ["10001.1", "1"], ["10040", "1"]]);
const trade = (side: "buy" | "sell", price: string, quantity: string): Trade => ({ id: "1", side, price, quantity, time: 0 });
const T0 = 1_000_000 * TICK_MS;

describe("sampleBook", () => {
  it("sums price × quantity by distance from the mid", () => {
    const s = sampleBook(simple())!;
    expect(s.mid).toBe(10000);
    expect(s.amounts[0]).toBeCloseTo(30000.3, 1); // +0.1 bps
    expect(s.amounts[4]).toBeCloseTo(10001.1, 1); // +1.1 bps
    expect(s.amounts[400]).toBeCloseTo(9999.9, 1);
    expect(s.amounts[404]).toBeCloseTo(19997.8, 1);
    expect(s.askReach).toBeCloseTo(40);
    expect(s.bidReach).toBeCloseTo(20);
  });

  it("has nothing to say about a stale or one-sided book", () => {
    const b = simple();
    b.stale();
    expect(sampleBook(b)).toBeUndefined();
    expect(sampleBook(book([], [["1", "1"]]))).toBeUndefined();
  });

  it("counts levels past the mid of a crossed book as at the mid", () => {
    const s = sampleBook(book([["10001", "1"]], [["9999", "1"]]))!;
    expect(s.amounts[0]).toBe(9999);
    expect(s.amounts[400]).toBe(10001);
  });
});

describe("views", () => {
  const options = { columns: 4, ticks: 1, rows: 50, bps: 50 };
  const row = (v: LiquidityView, group: number, i: number) => v.book[v.slot(group) * v.options.rows * 2 + i];

  it("tells empty, out of reach and never recorded apart", () => {
    const store = new LiquidityStore();
    store.record(T0, () => sampleBook(simple()));
    const v = new LiquidityView(options);
    v.update(store);
    expect(row(v, v.newest, 0)).toBeCloseTo(30000.3, 1);
    expect(row(v, v.newest, 10)).toBe(0); // no orders 10 bps up, but the book reaches 40
    expect(row(v, v.newest, 45)).toBe(UNKNOWN);
    expect(row(v, v.newest, 50 + 25)).toBe(UNKNOWN); // bids reach 20
    expect(row(v, v.newest - 1, 0)).toBe(NOTHING);
    expect(v.totals()!.mid).toBe(10000);
  });

  it("records a tick once and leaves skipped or stale ones as gaps", () => {
    const store = new LiquidityStore();
    expect(store.record(T0, () => sampleBook(simple()))).toBe(true);
    expect(store.record(T0 + 100, () => sampleBook(simple()))).toBe(false);
    store.record(T0 + 2 * TICK_MS, () => sampleBook(simple()));
    store.record(T0 + 3 * TICK_MS, () => undefined);
    const v = new LiquidityView(options);
    v.update(store);
    expect([3, 2, 1, 0].map((n) => row(v, v.newest - n, 0)! > 0)).toEqual([true, false, true, false]);
    expect(row(v, v.newest, 0)).toBe(UNKNOWN);
    expect(v.totals()).toBeUndefined();
    expect(v.best).toBeUndefined();
  });

  it("knows the best prices of the newest column, and keeps them while not updated", () => {
    const store = new LiquidityStore();
    store.record(T0, () => sampleBook(simple()));
    const v = new LiquidityView(options);
    v.update(store);
    expect(v.best).toEqual({ bid: 9999.9, ask: 10000.1 });
    store.record(T0 + TICK_MS, () => sampleBook(book([["9998", "1"]], [["9999", "1"]])));
    expect(v.best).toEqual({ bid: 9999.9, ask: 10000.1 });
    v.update(store);
    expect(v.best).toEqual({ bid: 9998, ask: 9999 });
  });

  it("puts trades in the tick they arrived in, by taker side", () => {
    const store = new LiquidityStore();
    store.record(T0, () => undefined);
    store.trade([trade("buy", "100", "2"), trade("buy", "100", "1"), trade("sell", "50", "1")]);
    store.record(T0 + TICK_MS, () => undefined);
    store.trade([trade("sell", "10", "1")]);
    const v = new LiquidityView(options);
    v.update(store);
    const at = (group: number) => [...v.trades.subarray(v.slot(group) * 2, v.slot(group) * 2 + 2)];
    expect(at(v.newest - 1)).toEqual([300, 50]);
    expect(at(v.newest)).toEqual([0, 10]);
    expect(v.tradePeak).toBe(300);
  });

  it("does not call a trade stream that is down quiet", () => {
    const store = new LiquidityStore();
    store.record(T0, () => undefined);
    store.record(T0 + TICK_MS, () => undefined, false);
    store.record(T0 + 3 * TICK_MS, () => undefined);
    const v = new LiquidityView(options);
    v.update(store);
    expect([3, 2, 1, 0].map((n) => v.trades[v.slot(v.newest - n) * 2])).toEqual([0, UNKNOWN, UNKNOWN, 0]);
    const wide = new LiquidityView({ ...options, ticks: 4 });
    wide.update(store);
    expect(wide.trades[wide.slot(wide.newest) * 2]).toBe(0); // up for part of it
  });

  it("widens columns by keeping the last book and adding up trades", () => {
    const store = new LiquidityStore();
    for (let i = 0; i < 4; i++) {
      store.record(T0 + i * TICK_MS, () => sampleBook(book([["9999", String(i + 1)]], [["10001", "1"]])));
      store.trade([trade("buy", "1", "1")]);
    }
    const v = new LiquidityView({ ...options, ticks: 4, bps: 25 });
    v.update(store);
    expect(row(v, v.newest, 50 + 2)).toBe(4 * 9999); // 1 bp, half-bp rows
    expect(v.trades[v.slot(v.newest) * 2]).toBe(4);
  });

  it("matches a fresh view after updating step by step, across long gaps too", () => {
    const store = new LiquidityStore();
    const stepped = new LiquidityView(options);
    for (const i of [0, 1, 2, 5, 6, 30, 31]) {
      store.record(T0 + i * TICK_MS, () => sampleBook(book([["9999", String(i + 1)]], [["10001", "1"]])));
      stepped.update(store);
      const fresh = new LiquidityView(options);
      fresh.update(store);
      expect(stepped.book).toEqual(fresh.book);
      expect(stepped.peak).toBe(fresh.peak);
    }
  });

  it("adds amounts up from the mid, each side its own, unknown staying unknown", () => {
    const store = new LiquidityStore();
    store.record(T0, () => sampleBook(simple()));
    store.record(T0 + TICK_MS, () => undefined);
    const v = new LiquidityView(options);
    v.update(store);
    const step = v.book.slice();
    const { peak } = v;
    const totals = v.totals();
    v.setMode("cumulative");
    const g = v.newest - 1;
    expect(row(v, g, 0)).toBeCloseTo(30000.3, 0);
    expect(row(v, g, 1)).toBeCloseTo(40001.4, 0);
    expect(row(v, g, 10)).toBeCloseTo(40001.4, 0); // no orders there: the total so far
    expect(row(v, g, 40)).toBeCloseTo(50041.4, 0);
    expect(row(v, g, 45)).toBe(UNKNOWN);
    expect(row(v, g, 50)).toBeCloseTo(9999.9, 0); // bids start over
    expect(row(v, g, 50 + 1)).toBeCloseTo(29997.7, 0);
    expect(row(v, v.newest, 0)).toBe(UNKNOWN);
    expect(row(v, g - 1, 0)).toBe(NOTHING);
    expect(v.peak).toBeCloseTo(50041.4, 0);
    expect(v.totals()).toEqual(totals);
    // Columns that come later follow the mode, and going back restores what was drawn.
    store.record(T0 + 2 * TICK_MS, () => sampleBook(simple()));
    v.update(store);
    expect(row(v, v.newest, 1)).toBeCloseTo(40001.4, 0);
    v.setMode("step");
    expect(row(v, g, 1)).toBe(step[v.slot(g) * 100 + 1]);
    expect(v.peak).toBe(peak);
  });

  it("forgets what has left the ring", () => {
    const store = new LiquidityStore();
    store.record(T0, () => sampleBook(simple()));
    store.record(T0 + 1199 * TICK_MS, () => undefined);
    const tick = T0 / TICK_MS;
    const out = new Float32Array(100);
    expect(store.column(tick, 1, 50, 50, out).mid).toBe(10000);
    store.record(T0 + 1200 * TICK_MS, () => undefined);
    store.column(tick, 1, 50, 50, out);
    expect(out[0]).toBe(NOTHING);
  });

  it("offers only ranges and spans that divide evenly into what is recorded", () => {
    for (const r of RANGES) expect((r.bps / r.rows / 0.25) % 1).toBe(0);
    for (const s of SPANS) {
      expect(s.columns * s.ticks * TICK_MS).toBe(s.seconds * 1000);
      expect(s.columns * s.ticks).toBeLessThanOrEqual(1200);
    }
  });
});

it("gives a row's prices around the mid", () => {
  const o = { columns: 1, ticks: 1, rows: 50, bps: 50 };
  expect(rowPrices("ask", 1, 10000, o).map(Math.round)).toEqual([10001, 10002]);
  expect(rowPrices("bid", 0, 10000, o).map(Math.round)).toEqual([9999, 10000]);
});

it("scales heights from 0 to 1", () => {
  for (const s of ["linear", "sqrt", "log"] as const) {
    expect(scaled(0, s)).toBe(0);
    expect(scaled(1, s)).toBeCloseTo(1);
  }
  expect(scaled(0.25, "sqrt")).toBe(0.5);
});
