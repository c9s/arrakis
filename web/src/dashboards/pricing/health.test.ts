import { describe, expect, it } from "vitest";

import type { BookQuote, IndexPrice } from "@/lib/pricing/protocol";

import { countedShare, duration, sourceRows, strip } from "./health";

const index: IndexPrice = {
  type: "index",
  name: "BTCUSDT",
  quote: "USDT",
  at: 0,
  index: "100",
  median: "100",
  converted: {},
  sources: [
    { topic: "binance:spot:depth:BTCUSDT", price: "100.1", weight: "0.6", status: "included" },
    { topic: "max:spot:depth:BTCUSDT", price: "103", weight: "0", status: "outlier" },
    { topic: "kraken:spot:depth:BTCUSDT", price: null, weight: "0", status: "no_book" },
    { topic: "okx:spot:depth:BTCUSDT", price: "99.9", weight: "0.4", status: "included" },
  ],
} as IndexPrice;

describe("health", () => {
  it("puts the sources to look at first", () => {
    const quotes = new Map([
      ["binance:spot:depth:BTCUSDT", { synced: true, book_time: 40_000 } as BookQuote],
      ["okx:spot:depth:BTCUSDT", { synced: true, book_time: 1_000 } as BookQuote],
    ]);
    const md = new Map([["binance:spot:depth:BTCUSDT", { topic: "", updates: 1, last_update: 0, gaps: 2, drops: 0, last_stale: 5 }]]);
    const rows = sourceRows([index], quotes, md, new Map(), 41_000);
    expect(rows.map((r) => [r.info.exchange, r.tone, r.note])).toEqual([
      ["kraken", "bad", "No book"],
      ["max", "warn", "Outlier: too far from the median"],
      ["okx", "warn", "Quiet 40 s"],
      ["binance", "ok", "Resynced 2×"],
    ]);
    expect(rows[3]!.deviationBps).toBeCloseTo(10);
  });

  it("draws a weight series as cells", () => {
    const series = { t: [0, 1, 2, 5, 6], v: [0.5, 0.5, 0, 0.4, 0.4] };
    expect(strip(series, 0, 8, 4)).toEqual(["in", "out", "in", "in"]);
    expect(strip(series, 0, 10, 5)).toEqual(["in", "out", "in", "in", "none"]);
    expect(countedShare(series)).toBeCloseTo(0.8);
    expect([duration(5_000), duration(95_000), duration(3_700_000)]).toEqual(["5 s", "1 m 35 s", "1 h 1 m"]);
  });
});
