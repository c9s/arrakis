import { describe, expect, it } from "vitest";

import { OrderBook } from "./book";

const levels = (bids: [string, string][], asks: [string, string][], update_id = 1) => ({ bids, asks, update_id, event_time: 1000 });

describe("OrderBook", () => {
  it("sorts both sides best first with cumulative quantities", () => {
    const book = new OrderBook();
    book.snapshot(levels([["99.0", "1"], ["100.0", "2"]], [["102.0", "4"], ["101.0", "3"]]));
    const { bids, asks } = book.sides();
    expect(bids.map((l) => [l.price, l.cumulative])).toEqual([["100.0", 2], ["99.0", 3]]);
    expect(asks.map((l) => [l.price, l.cumulative])).toEqual([["101.0", 3], ["102.0", 7]]);
    expect(book.mid()).toBe(100.5);
  });

  it("applies deltas: zero removes, others set", () => {
    const book = new OrderBook();
    book.snapshot(levels([["100", "2"]], [["101", "3"]]));
    book.delta(levels([["100", "0"], ["99.5", "1.5"]], [["101", "0.00000000"], ["101.5", "1"]], 2));
    expect(book.bestBid()?.price).toBe("99.5");
    expect(book.bestAsk()?.price).toBe("101.5");
    expect(book.updateId).toBe(2);
    expect(book.size).toEqual({ bids: 1, asks: 1 });
  });

  it("a snapshot replaces everything; stale hides the mid", () => {
    const book = new OrderBook();
    book.snapshot(levels([["100", "2"]], [["101", "3"]]));
    book.stale();
    expect(book.mid()).toBeUndefined();
    book.snapshot(levels([["50", "1"]], [["51", "1"]]));
    expect(book.sides().bids).toHaveLength(1);
    expect(book.mid()).toBe(50.5);
  });
});
