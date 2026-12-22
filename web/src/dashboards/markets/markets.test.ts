import { describe, expect, it } from "vitest";

import { collapseTrades, counterpart, defaultMarket, groupMarkets, largeTradeFloor, quoteFromTicker, topTenthCut } from "./markets";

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
