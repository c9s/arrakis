import { describe, expect, it } from "vitest";

import { groupMarkets } from "@/dashboards/markets/markets";

import {
  coinMarkets,
  commonCoins,
  compareQuotes,
  compareVenues,
  defaultVenues,
  formatQuotes,
  parseQuotes,
  pickMarket,
  splitSymbol,
  symbolLabel,
} from "./compare";
import { priceUnit, rate, ratesFrom, rateTopics } from "./rates";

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
  "max:spot:depth:BTCTWD",
  "backpack:spot:depth:BTCUSDC",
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

  it("lists the coins every selected venue has against any quote, majors first", () => {
    expect(commonCoins(venues, ["binance:spot", "kraken:spot", "max:spot"])).toEqual(["BTC", "ETH"]);
    expect(commonCoins(venues, ["binance:spot", "backpack:spot"])).toEqual(["BTC"]);
    expect(commonCoins(venues, [])).toEqual([]);
  });

  it("shows a venue in the picked quote, else in the preferred one it has", () => {
    const max = venues.find((g) => g.venue === "max:spot")!;
    const btc = coinMarkets(max, "BTC");
    expect(btc.map((m) => m.symbol)).toEqual(["BTCUSDT", "BTCTWD"]);
    expect(pickMarket(btc, "TWD")!.symbol).toBe("BTCTWD");
    expect(pickMarket(btc, undefined)!.symbol).toBe("BTCUSDT");
    expect(pickMarket(coinMarkets(max, "ETH"), "TWD")!.symbol).toBe("ETHUSDT");
    expect(pickMarket(coinMarkets(max, "SOL"), "TWD")).toBeUndefined();
  });

  it("writes the picked quotes in the URL and reads them back", () => {
    const text = "max:spot:TWD,binance:usdt_futures:USDT";
    expect(formatQuotes(parseQuotes(text))).toBe(text);
    expect([...parseQuotes("max:spot:TWD,,junk,x:")]).toEqual([["max:spot", "TWD"]]);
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

describe("rates", () => {
  const all = ["max:spot:depth:USDTTWD", "coinbase:spot:depth:USDTUSD", "bitfinex:spot:depth:USDTUSD", "binance:spot:depth:USDCUSDT"];

  it("asks only for the published books of the quotes at hand", () => {
    expect(rateTopics(["USDT", "TWD"], all)).toEqual(["max:spot:depth:USDTTWD"]);
    expect(rateTopics(["USD", "USDC"], all.slice(0, 2))).toEqual(["coinbase:spot:depth:USDTUSD"]);
  });

  it("converts through USDT, by the first book with a mid", () => {
    const rates = ratesFrom(
      new Map([
        ["max:spot:depth:USDTTWD", 32],
        ["coinbase:spot:depth:USDTUSD", undefined],
        ["bitfinex:spot:depth:USDTUSD", 0.8],
      ]),
    );
    expect(rate(rates, "TWD", "USDT")).toBe(1 / 32);
    expect(rate(rates, "TWD", "USD")).toBeCloseTo(0.8 / 32);
    expect(rate(rates, "USDC", "USDT")).toBeUndefined();
    expect(rate(rates, "USDC", "USDC")).toBe(1);
    expect(priceUnit(rates, "USDT", "TWD")).toEqual({ quote: "TWD", rate: 32, dollars: 1 / 32 });
  });
});
