import { describe, expect, it } from "vitest";

import type { BookQuote } from "@/lib/pricing/protocol";

import { bestPair, matrix, netBps, offer, spreadFill } from "./spreads";

function quote(over: Partial<BookQuote> = {}): BookQuote {
  return {
    type: "book",
    topic: "binance:spot:depth:BTCUSDT",
    quote: "USDT",
    synced: true,
    at: 0,
    book_time: 0,
    bid: "99",
    ask: "101",
    mid: "100",
    fee: "0.001",
    bid_after_fee: "98.901",
    ask_after_fee: "101.101",
    depth: {
      notional: "10000",
      currency: "USD",
      notional_in_quote: "10000",
      sell: { average: "98.5", worst: "98", quantity: "1" },
      buy: { average: "101.5", worst: "102", quantity: "1" },
      sell_after_fee: "98.4",
      buy_after_fee: "101.6",
    },
    liquidity: { band: "0.01", bid: null, ask: null, bid_in_currency: null, ask_in_currency: null, currency: "USD" },
    ...over,
  };
}

describe("spreads", () => {
  it("reads a venue's offer at the top or over the notional, with or without fees, in USDT", () => {
    expect(offer(quote(), "top", false, 1)).toEqual({ buy: 101, sell: 99 });
    expect(offer(quote(), "top", true, 1)).toEqual({ buy: 101.101, sell: 98.901 });
    expect(offer(quote(), "notional", true, 1)).toEqual({ buy: 101.6, sell: 98.4 });
    const usdc = offer(quote({ quote: "USDC" }), "top", false, 1.001);
    expect(usdc.buy).toBeCloseTo(101.101);
    expect(offer(quote({ synced: false }), "top", false, 1)).toEqual({ buy: undefined, sell: undefined });
  });

  it("finds the pair that pays most", () => {
    const offers = [
      { buy: 100, sell: 99 },
      { buy: 102, sell: 100.5 },
      { buy: undefined, sell: 98 },
    ];
    expect(netBps(offers[0]!, offers[1]!)).toBeCloseTo(50);
    const m = matrix(offers);
    expect(m[0]![0]).toBeUndefined();
    expect(m[2]![0]).toBeUndefined();
    expect(bestPair(m)).toEqual([0, 1, m[0]![1]]);
    expect(spreadFill(5)).toContain("51,140,237");
    expect(spreadFill(-5)).toContain("141,152,168");
  });
});
