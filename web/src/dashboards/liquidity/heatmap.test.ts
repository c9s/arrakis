import { describe, expect, it } from "vitest";

import { OrderBook } from "@/lib/marketdata/book";
import type { Level, Trade } from "@/lib/marketdata/protocol";

import { binPrices, CIRCLE, Circles, COLUMN_MS, COLUMNS, HeatStore, lod, niceStep, priceGrid, profile, timeStep } from "./heatmap";
import { BookRead, NOTHING, UNKNOWN } from "./liquidity";

function book(bids: Level[], asks: Level[]): OrderBook {
  const b = new OrderBook();
  b.snapshot({ bids, asks, update_id: 1, event_time: 0 });
  return b;
}
const trade = (side: "buy" | "sell", price: string, quantity: string): Trade => ({ id: "1", side, price, quantity, time: 0 });
const C0 = 1_000_000;
const T0 = C0 * COLUMN_MS;

/** Mid 10000, tick 0.1, so bins of 0.2. */
const simple = (wall = "1") => book([["9999.9", "1"], ["9999", wall], ["9990", "1"]], [["10000.1", "1"], ["10005", "2"], ["10010", "1"]]);

function record(store: HeatStore, now: number, b: OrderBook | undefined): void {
  const read = new BookRead();
  const ok = b !== undefined && read.read(b);
  store.record(now, ok ? read : undefined, b);
}

describe("priceGrid", () => {
  it("is a round multiple of the tick, at least 0.2 bps wide", () => {
    expect(priceGrid(simple(), 10000)).toEqual({ step: 0.2, decimals: 1, tick: 0.1, tickDecimals: 1 });
    expect(priceGrid(book([["48999.90", "1"], ["48999.80", "1"]], [["49000.10", "1"]]), 49000)).toEqual({ step: 1, decimals: 0, tick: 0.1, tickDecimals: 1 });
  });
  it("is the tick itself where that is already wide", () => {
    expect(priceGrid(book([["0.7862", "1"]], [["0.7863", "1"], ["0.7865", "1"]]), 0.78625)).toEqual({ step: 0.0001, decimals: 4, tick: 0.0001, tickDecimals: 4 });
  });
  it("finds ticks that are not a power of ten", () => {
    expect(priceGrid(book([["99.5", "1"], ["99", "1"]], [["100", "1"], ["101.5", "1"]]), 99.75).step).toBe(0.5);
  });
});

describe("binPrices", () => {
  it("names the ticks a bin holds, one or several", () => {
    const one = binPrices({ step: 0.001, decimals: 3, tick: 0.001, tickDecimals: 3 }, 33086);
    expect(one[0]).toBeCloseTo(33.086, 9);
    expect(one[1]).toBeCloseTo(33.086, 9);
    expect(binPrices({ step: 1, decimals: 0, tick: 0.1, tickDecimals: 1 }, 48900, 2)[1]).toBeCloseTo(48901.9, 9);
  });
});

describe("HeatStore", () => {
  it("keeps amounts by absolute price", () => {
    const s = new HeatStore();
    record(s, T0, simple("5"));
    expect(s.at(C0, s.bin(9999))).toBeCloseTo(49995, 0);
    expect(s.at(C0, s.bin(10005))).toBeCloseTo(20010, 0);
    expect(s.at(C0, s.bin(10002))).toBe(0);
  });

  it("averages the samples of a second", () => {
    const s = new HeatStore();
    record(s, T0, simple("4"));
    for (const ms of [250, 500, 750]) record(s, T0 + ms, book([["9999.9", "1"], ["9990", "1"]], [["10000.1", "1"], ["10010", "1"]]));
    expect(s.at(C0, s.bin(9999))).toBeCloseTo(9999, 0);
  });

  it("does not know prices past the book, seconds without one, or times before it began", () => {
    const s = new HeatStore();
    record(s, T0, simple());
    record(s, T0 + 1000, undefined);
    record(s, T0 + 3000, simple());
    expect(s.at(C0, s.bin(9989))).toBe(UNKNOWN);
    expect(s.at(C0, s.bin(10011))).toBe(UNKNOWN);
    expect(s.at(C0 + 1, s.bin(9999))).toBe(UNKNOWN);
    expect(s.at(C0 + 2, s.bin(9999))).toBe(UNKNOWN); // skipped altogether
    expect(s.at(C0 - 1, s.bin(9999))).toBe(NOTHING);
    expect(s.at(C0 + 4, s.bin(9999))).toBe(NOTHING);
  });

  it("keeps a wall at its price while the mid moves", () => {
    const s = new HeatStore();
    record(s, T0, simple("5"));
    record(s, T0 + 1000, book([["9999", "5"], ["9990", "1"]], [["9999.5", "1"], ["10010", "1"]]));
    expect(s.meta[(C0 % COLUMNS) * 4]).not.toBe(s.meta[((C0 + 1) % COLUMNS) * 4]);
    expect(s.at(C0 + 1, s.bin(9999))).toBe(s.at(C0, s.bin(9999)));
  });

  it("forgets what is over an hour old, trades too", () => {
    const s = new HeatStore();
    record(s, T0, simple());
    s.trade([trade("buy", "10000.1", "1")]);
    record(s, T0 + COLUMNS * 1000, simple());
    expect(s.at(C0, s.bin(9999))).toBe(NOTHING);
    expect(profile(s, C0, C0 + COLUMNS, 1).rows.size).toBe(0);
  });

  it("does not let one huge order set the brightest color", () => {
    const s = new HeatStore();
    const levels = (from: number): Level[] => Array.from({ length: 200 }, (_, i) => [(from + i * 0.2).toFixed(1), i === 100 && from < 10000 ? "1000000" : "1"]);
    record(s, T0, book(levels(9960), levels(10000.2)));
    expect(s.ceiling(C0, C0, s.bin(9960), s.bin(10040))).toBeLessThan(11000);
    expect(new HeatStore().ceiling(0, 10, 0, 10)).toBe(0);
  });
});

describe("profile", () => {
  it("sums trades by price over the columns asked for", () => {
    const s = new HeatStore();
    record(s, T0, simple());
    s.trade([trade("buy", "10000.1", "1"), trade("sell", "10000", "2")]);
    record(s, T0 + 1000, simple());
    s.trade([trade("buy", "9990", "1")]);
    const p = profile(s, C0, C0 + 1, 1);
    expect(p.rows.size).toBe(2);
    expect(p.poc).toMatchObject({ bin: s.bin(10000), sell: 20000 });
    expect(p.poc!.buy).toBeCloseTo(10000.1);
    expect(profile(s, C0 + 1, C0 + 1, 1).poc!.bin).toBe(s.bin(9990));
  });
});

describe("Circles", () => {
  it("joins trades of a side that would overlap, at their average place", () => {
    const s = new HeatStore();
    record(s, T0, simple());
    s.trade([trade("buy", "10000", "1"), trade("sell", "10000", "3")]);
    record(s, T0 + 1000, simple());
    s.trade([trade("buy", "10000", "1")]);
    const c = new Circles();
    c.update(s, C0, C0 + 1, 2, 4, 0);
    expect(c.count).toBe(2);
    expect([...c.data.slice(0, CIRCLE)]).toEqual([-0.5, s.bin(10000) + 0.5, -30000]); // the larger first
    expect([...c.data.slice(CIRCLE, 2 * CIRCLE)]).toEqual([0, s.bin(10000) + 0.5, 20000]);
    c.update(s, C0, C0 + 1, 1, 4, 0);
    expect(c.count).toBe(3);
    c.update(s, C0, C0 + 1, 1, 4, 15000);
    expect(c.count).toBe(1);
  });

  it("adds trades to a group still filling, and keeps finished ones", () => {
    const s = new HeatStore();
    const c = new Circles();
    record(s, T0, simple());
    s.trade([trade("buy", "10000", "1")]);
    c.update(s, C0, C0, 1, 1, 0);
    s.trade([trade("buy", "10000", "1")]);
    c.update(s, C0, C0, 1, 1, 0);
    expect(c.peak).toBe(20000);
    for (let i = 1; i < 5; i++) record(s, T0 + i * 1000, simple());
    c.update(s, C0, C0 + 4, 1, 1, 0);
    expect(c.data[0]).toBe(-3.5);
    expect(c.peak).toBe(20000);
  });
});

describe("steps", () => {
  it("are round", () => {
    expect(niceStep(0.3)).toBeCloseTo(0.5);
    expect(niceStep(20)).toBe(20);
    expect(niceStep(7)).toBe(10);
    expect(timeStep(40)).toBe(60);
    expect(lod(0.33, 8)).toBe(32);
    expect(lod(10, 8)).toBe(1);
  });
});
