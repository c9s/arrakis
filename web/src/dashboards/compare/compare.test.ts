import { describe, expect, it } from "vitest";

import { groupMarkets } from "@/dashboards/markets/markets";

import { commonSymbols, compareQuotes, compareVenues, defaultVenues, splitSymbol, symbolLabel } from "./compare";

const topics = [
  "binance:spot:depth:BTCUSDT",
  "binance:spot:trade:BTCUSDT",
  "binance:spot:depth:ETHUSDT",
  "binance:spot:depth:XRPUSDT",
  "binance:spot:kline:DOGEUSDT:1m",
  "kraken:spot:depth:BTCUSDT",
  "kraken:spot:trade:ETHUSDT",
  "kraken:spot:depth:BTCUSD",
  "max:spot:depth:USDTTWD",
  "max:spot:trade:BTCUSDT",
  "max:spot:depth:ETHUSDT",
  "binance:usdt_futures:depth:BTCUSDT",
];

describe("compare", () => {
  const venues = compareVenues(groupMarkets(topics));

  it("leaves out markets with neither a book nor trades", () => {
    const binance = venues.find((g) => g.venue === "binance:spot")!;
    expect(binance.markets.map((m) => m.symbol)).toEqual(["BTCUSDT", "ETHUSDT", "XRPUSDT"]);
  });

  it("defaults to binance, kraken and max spot", () => {
    expect(defaultVenues(venues)).toEqual(["binance:spot", "kraken:spot", "max:spot"]);
  });

  it("lists the symbols every selected venue has, majors first", () => {
    expect(commonSymbols(venues, ["binance:spot", "kraken:spot", "max:spot"])).toEqual(["BTCUSDT", "ETHUSDT"]);
    expect(commonSymbols(venues, ["binance:spot", "binance:usdt_futures"])).toEqual(["BTCUSDT"]);
    expect(commonSymbols(venues, [])).toEqual([]);
  });

  it("splits symbols at known quotes", () => {
    expect(splitSymbol("USDCUSDT")).toEqual(["USDC", "USDT"]);
    expect(splitSymbol("MAXTWD")).toEqual(["MAX", "TWD"]);
    expect(symbolLabel("BTCUSD")).toBe("BTC/USD");
    expect(symbolLabel("WEIRD")).toBe("WEIRD");
  });

  it("marks the best bid and ask across venues", () => {
    const { rows, crossed } = compareQuotes([
      { venue: "a", bid: 100, ask: 101 },
      { venue: "b", bid: 100.5, ask: 102 },
      { venue: "c" },
    ]);
    expect(rows.map((r) => [r.bestBid, r.bestAsk])).toEqual([
      [false, true],
      [true, false],
      [false, false],
    ]);
    expect(rows[0]!.spreadBp).toBeCloseTo((1 / 100.5) * 1e4);
    expect(rows[0]!.vsAverageBp! + rows[1]!.vsAverageBp!).toBeCloseTo(0);
    expect(rows[2]!.mid).toBeUndefined();
    expect(crossed).toBe(false);
    expect(compareQuotes([{ venue: "a", bid: 102, ask: 103 }, { venue: "b", bid: 100, ask: 101 }]).crossed).toBe(true);
  });
});
