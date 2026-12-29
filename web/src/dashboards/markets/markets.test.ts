import { describe, expect, it } from "vitest";

import {
  classifyTrades,
  collapseTrades,
  counterpart,
  defaultMarket,
  groupMarkets,
  dustLevelCeiling,
  groupSide,
  groupSteps,
  largeLevelFloor,
  largeTradeFloor,
  quoteFromTicker,
  stepDecimals,
  topTenthCut,
} from "./markets";

const topics = [
  "binance:usdt_futures:depth:BTCUSDT",
  "binance:spot:kline:ETHUSDT:1m",
  "binance:spot:kline:BTCUSDT:1h",
  "binance:spot:kline:BTCUSDT:1m",
  "binance:spot:depth:BTCUSDT",
  "binance:spot:trade:BTCUSDT",
  "binance:spot:ticker:BTCUSDT",
  "binance:spot:book_ticker:BTCUSDT",
];

describe("groupMarkets", () => {
  it("groups by venue, spot first, symbols sorted, shortest interval first", () => {
    const groups = groupMarkets(topics);
    expect(groups.map((g) => g.label)).toEqual(["BINANCE · SPOT", "BINANCE · USDT-M"]);
    const [spot, perp] = groups;
    expect(spot!.markets.map((m) => m.symbol)).toEqual(["BTCUSDT", "ETHUSDT"]);
    expect(spot!.markets[0]!.klines.map((k) => k.interval)).toEqual(["1m", "1h"]);
    expect(spot!.markets[0]!.depth).toBe("binance:spot:depth:BTCUSDT");
    expect(spot!.markets[0]!.trades).toBe("binance:spot:trade:BTCUSDT");
    expect(spot!.markets[0]!.ticker).toBe("binance:spot:ticker:BTCUSDT");
    expect(perp!.markets[0]!.klines).toEqual([]);
  });

  it("opens a market with klines and a book, and finds its counterpart", () => {
    const groups = groupMarkets(topics);
    const m = defaultMarket(groups)!;
    expect(m.id).toBe("binance:spot:BTCUSDT");
    expect(counterpart(m, groups, "usdt_futures")?.depth).toBe("binance:usdt_futures:depth:BTCUSDT");
    expect(defaultMarket([])).toBeUndefined();
  });
});

describe("quoteFromTicker", () => {
  it("prices from the 24h window with the decimals the prices use", () => {
    const q = quoteFromTicker({
      open: "40000.00000000", high: "40500.10000000", low: "39500.00000000", last: "40100.00000000",
      volume: "1", quote_volume: "1", trade_count: 1, window_start: 5, event_time: 6,
    })!;
    expect(q).toMatchObject({ last: 40100, basis: "24h", since: 5, decimals: 1 });
    expect(q.change).toBeCloseTo(0.0025);
    expect(quoteFromTicker(null)).toBeUndefined();
  });
});

describe("large trades", () => {
  it("cuts at the 90th percentile when the top tenth stands out", () => {
    const values = [1, 1, 1, 1, 1, 1, 1, 1, 1, 5, 9];
    expect(topTenthCut(values)).toBe(5);
    expect(topTenthCut([1, 2, 3])).toBe(Infinity);
    expect(topTenthCut(Array(20).fill(2))).toBe(Infinity);
  });

  it("needs 10,000 in dollar quotes only", () => {
    expect(largeTradeFloor("USDT")).toBe(10_000);
    expect(largeTradeFloor("USD")).toBe(10_000);
    expect(largeTradeFloor("TWD")).toBeUndefined();
    expect(largeTradeFloor("TWD", 1 / 33.05)).toBe(330_000);
    expect(largeTradeFloor(undefined)).toBeUndefined();
  });
});

describe("collapseTrades", () => {
  const t = (id: string, time: number, price: string, quantity: string, side: "buy" | "sell" = "buy") => ({
    id,
    time,
    price,
    quantity,
    side,
  });

  it("joins neighbours with the same millisecond, price, size and side", () => {
    const runs = collapseTrades([
      t("5", 1000, "10", "1"),
      t("4", 1000, "10", "1"),
      t("3", 1000, "10", "1"),
      t("2", 1000, "10", "2"),
      t("1", 999, "10", "2"),
    ]);
    expect(runs.map((r) => [r.trade.id, r.count])).toEqual([
      ["5", 3],
      ["2", 1],
      ["1", 1],
    ]);
  });

  it("keeps different sides and non-neighbours apart", () => {
    const runs = collapseTrades([t("3", 1, "10", "1", "buy"), t("2", 1, "10", "1", "sell"), t("1", 1, "10", "1", "buy")]);
    expect(runs.map((r) => r.count)).toEqual([1, 1, 1]);
  });
});

describe("classifyTrades", () => {
  const trade = (id: number, price: string, quantity: string, time = id) => ({ id: String(id), price, quantity, side: "buy" as const, time });

  it("marks large trades over the floor and possible icebergs", () => {
    // 20 small trades of 100 USDT, one of 12,000, and three identical 4,000 fills in one millisecond.
    const sample = [
      trade(100, "100", "120"),
      trade(99, "100", "40", 50),
      trade(98, "100", "40", 50),
      trade(97, "100", "40", 50),
      ...Array.from({ length: 20 }, (_, i) => trade(i, "100", "1")),
    ];
    const { runs, floor } = classifyTrades(sample, "USDT");
    expect(floor).toBe(10_000);
    expect(runs[0]).toMatchObject({ large: true, iceberg: false, notional: 12_000 });
    expect(runs[1]).toMatchObject({ count: 3, iceberg: true, notional: 12_000 });
    expect(runs.slice(2).some((r) => r.large || r.iceberg)).toBe(false);
  });

  it("needs three fills and 10,000 in all for an iceberg, and a dollar quote", () => {
    const two = [trade(2, "100", "60", 5), trade(1, "100", "60", 5)];
    expect(classifyTrades(two, "USDT").runs[0]!.iceberg).toBe(false);
    const small = [trade(3, "100", "30", 5), trade(2, "100", "30", 5), trade(1, "100", "30", 5)];
    expect(classifyTrades(small, "USDT").runs[0]!.iceberg).toBe(false);
    const twd = [trade(3, "100", "40", 5), trade(2, "100", "40", 5), trade(1, "100", "40", 5)];
    expect(classifyTrades(twd, "TWD").runs[0]!.iceberg).toBe(false);
    expect([largeLevelFloor("USDT"), largeLevelFloor("TWD")]).toEqual([20_000, undefined]);
    expect([dustLevelCeiling("USDC"), dustLevelCeiling("TWD")]).toEqual([30, undefined]);
  });
});

describe("book grouping", () => {
  it("offers steps from above the tick to about 0.2% of the price", () => {
    expect(groupSteps(2, 47_000)).toEqual([0.1, 1, 10]);
    expect(groupSteps(4, 0.78)).toEqual([0.001]);
    expect(groupSteps(2, 1530)).toEqual([0.1, 1]);
    expect(groupSteps(2, undefined)).toEqual([]);
    expect([stepDecimals(10), stepDecimals(1), stepDecimals(0.1), stepDecimals(0.001)]).toEqual([0, 0, 1, 3]);
  });

  it("merges levels by step: bids down, asks up, the first rows only", () => {
    const bids = [
      { p: 100.07, q: 1 },
      { p: 100.01, q: 2 },
      { p: 99.99, q: 3 },
      { p: 99.5, q: 4 },
      { p: 98.2, q: 5 },
    ];
    const rows = groupSide(bids, "bid", 1, 2);
    expect(rows.map((r) => [r.p, r.q, r.levels])).toEqual([
      [100, 3, 2],
      [99, 7, 2],
    ]);
    expect(rows[0]!.notional).toBeCloseTo(100.07 + 200.02);
    const asks = [
      { p: 100.01, q: 1 },
      { p: 100.9, q: 1 },
      { p: 101, q: 1 },
      { p: 101.2, q: 1 },
    ];
    expect(groupSide(asks, "ask", 1, 5).map((r) => [r.p, r.levels])).toEqual([
      [101, 3],
      [102, 1],
    ]);
    expect(groupSide(asks, "ask", undefined, 2).map((r) => r.p)).toEqual([100.01, 100.9]);
    // Float steps: 0.1 groups cleanly.
    expect(groupSide([{ p: 0.3, q: 1 }, { p: 0.29, q: 1 }], "bid", 0.1, 5).map((r) => r.p)).toEqual([0.3, 0.2]);
  });
});
