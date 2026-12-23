import { describe, expect, it } from "vitest";

import { crossPairs, impliedUsdUsdt, parBps, parTone, pegTone } from "./fx";

describe("fx", () => {
  it("finds venues quoting a base in both USD and USDT", () => {
    const topics = ["quote:kraken:spot:BTCUSD", "quote:kraken:spot:BTCUSDT", "quote:kraken:spot:ETHUSD", "quote:binance:spot:BTCUSDT", "index:BTCUSDT"];
    expect(crossPairs(topics)).toEqual([{ usd: "quote:kraken:spot:BTCUSD", usdt: "quote:kraken:spot:BTCUSDT", label: "kraken BTC" }]);
  });

  it("takes the median USDT per USD over the crosses", () => {
    expect(impliedUsdUsdt([{ usd: 100, usdt: 100.1 }, { usd: 50, usdt: 50.1 }, { usd: undefined, usdt: 1 }])).toBeCloseTo((1.001 + 1.002) / 2);
    expect(impliedUsdUsdt([])).toBeUndefined();
  });

  it("grades par and pegs", () => {
    expect(parBps(1.0012)).toBeCloseTo(12);
    expect([parTone(12), parTone(-60), parTone(150), parTone(undefined)]).toEqual(["ok", "warn", "bad", "bad"]);
    expect([pegTone(3), pegTone(-12), pegTone(40)]).toEqual(["ok", "warn", "bad"]);
  });
});
