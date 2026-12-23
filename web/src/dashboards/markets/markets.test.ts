import { describe, expect, it } from "vitest";

import {
  classifyTrades,
  collapseTrades,
  counterpart,
  defaultMarket,
  groupMarkets,
  dustLevelCeiling,
  largeLevelFloor,
  largeTradeFloor,
  quoteFromTicker,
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
