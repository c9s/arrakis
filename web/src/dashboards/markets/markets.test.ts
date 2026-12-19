import { describe, expect, it } from "vitest";

import { counterpart, defaultMarket, groupMarkets } from "./markets";

const topics = [
  "binance:usdt_futures:depth:BTCUSDT",
  "binance:spot:kline:ETHUSDT:1m",
  "binance:spot:kline:BTCUSDT:1h",
  "binance:spot:kline:BTCUSDT:1m",
  "binance:spot:depth:BTCUSDT",
  "okx:spot:trade:BTCUSDT",
];

describe("groupMarkets", () => {
  it("groups by venue, spot first, symbols sorted, shortest interval first", () => {
    const groups = groupMarkets(topics);
    expect(groups.map((g) => g.label)).toEqual(["BINANCE · SPOT", "BINANCE · USDT-M"]);
    const [spot, perp] = groups;
    expect(spot!.markets.map((m) => m.symbol)).toEqual(["BTCUSDT", "ETHUSDT"]);
    expect(spot!.markets[0]!.klines.map((k) => k.interval)).toEqual(["1m", "1h"]);
    expect(spot!.markets[0]!.depth).toBe("binance:spot:depth:BTCUSDT");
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
