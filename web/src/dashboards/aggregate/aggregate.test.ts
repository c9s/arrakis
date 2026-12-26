import { describe, expect, it } from "vitest";

import { aggregate, aggregateSteps, assignSlots, defaultStep, feeAdjusted, type VenueBook } from "./aggregate";

const lv = (p: number, q: number) => ({ p, q });

const A: VenueBook = { venue: "a", bids: [lv(100, 1), lv(99.5, 2), lv(98, 1)], asks: [lv(101, 1), lv(102.4, 3)], fee: 0.001 };
const B: VenueBook = { venue: "b", bids: [lv(100.2, 4), lv(99, 1)], asks: [lv(100.8, 2), lv(101.2, 1)], fee: 0.006 };

describe("aggregate", () => {
  it("groups levels by step and splits rows by venue", () => {
    const book = aggregate([A, B], 1, 10, false);
    expect(book.bids.map((r) => [r.p, r.q])).toEqual([
      [100, 5],
      [99, 3],
      [98, 1],
    ]);
    // Parts follow the input order, whatever came first in the row.
    expect(book.bids[0]!.parts.map((p) => [p.venue, p.q])).toEqual([
      ["a", 1],
      ["b", 4],
    ]);
    expect(book.asks.map((r) => [r.p, r.q])).toEqual([
      [101, 3],
      [102, 1],
      [103, 3],
    ]);
    expect(book.bids[0]!.notional).toBeCloseTo(100 + 100.2 * 4);
    expect(book.bestBid).toEqual({ p: 100.2, venue: "b" });
    expect(book.bestAsk).toEqual({ p: 100.8, venue: "b" });
    expect(book.crossed).toBe(false);
  });

  it("keeps only `rows` rows from the best", () => {
    const book = aggregate([A, B], 1, 2, false);
    expect(book.bids.map((r) => r.p)).toEqual([100, 99]);
    expect(book.asks.map((r) => r.p)).toEqual([101, 102]);
  });

  it("moves prices by each venue's taker fee", () => {
    expect(feeAdjusted(100, "bid", 0.01)).toBeCloseTo(99);
    expect(feeAdjusted(100, "ask", 0.01)).toBeCloseTo(101);
    expect(feeAdjusted(100, "ask", undefined)).toBe(100);
    const book = aggregate([A, B], 0.1, 50, true);
    // b's 100.2 bid nets 99.5988 after 0.6%: a's 100 (99.9 net) is now best.
    expect(book.bestBid!.venue).toBe("a");
    expect(book.bestBid!.p).toBeCloseTo(99.9);
    expect(book.bids[0]!.p).toBe(99.9);
    expect(book.bids[0]!.parts.map((p) => p.venue)).toEqual(["a"]);
    // Notional is what the taker gets after the fee.
    expect(book.bids[0]!.notional).toBeCloseTo(99.9);
  });

  it("flags a cross between venues, and fees can close it", () => {
    const C: VenueBook = { venue: "c", bids: [lv(101.1, 1)], asks: [lv(101.5, 1)], fee: 0.001 };
    expect(aggregate([A, C], 1, 5, false).crossed).toBe(true);
    // 101.1 x 0.999 = 100.9989 < 101 x 1.001 = 101.101
    expect(aggregate([A, C], 1, 5, true).crossed).toBe(false);
  });

  it("handles empty books", () => {
    const book = aggregate([{ venue: "x", bids: [], asks: [] }], 1, 5, true);
    expect(book).toEqual({ bids: [], asks: [], bestBid: undefined, bestAsk: undefined, crossed: false });
  });
});

describe("steps", () => {
  it("offers powers of ten up to about 0.5% of the price", () => {
    expect(aggregateSteps(2, 49_000)).toEqual([0.01, 0.1, 1, 10, 100]);
    expect(aggregateSteps(4, 0.12)).toEqual([0.0001]);
    expect(aggregateSteps(2, undefined)).toEqual([]);
  });

  it("defaults to the largest step within 1 bp", () => {
    expect(defaultStep([0.01, 0.1, 1, 10, 100], 49_000)).toBe(1);
    expect(defaultStep([0.0001], 0.12)).toBe(0.0001);
  });
});

describe("assignSlots", () => {
  it("keeps a venue's color while it stays picked", () => {
    const first = assignSlots(["a", "b", "c"], {});
    expect(first).toEqual({ a: 0, b: 1, c: 2 });
    // b dropped, d added: d takes b's free slot, a and c keep theirs.
    expect(assignSlots(["a", "c", "d"], first)).toEqual({ a: 0, c: 2, d: 1 });
  });
});
